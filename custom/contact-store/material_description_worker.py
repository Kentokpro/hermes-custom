"""Continuous bounded attachment work; every free slot is refilled immediately.

Uses the existing managed Hermes bootstrap. The independent host OFF/ON
controller is a separate unfinished E3 feature; SIGTERM stops new dispatches
and lets already submitted work finish or retain an unknown-outcome marker.
"""
from __future__ import annotations
import argparse
import asyncio
import fcntl
import json
import signal
from pathlib import Path
import sys
import time
from concurrent.futures import ThreadPoolExecutor
if __name__=='__main__':sys.path.insert(0,str(Path(__file__).resolve().parent))
from material_description_burst import effective_limit
from material_description_contract import MODEL,REASONING,ContractError

EXECUTOR_WORKERS=48


def configure_executor(loop):
    # The installed Codex async facade delegates its synchronous HTTP call to
    # asyncio.to_thread. On a four-core host the default pool has only eight
    # threads; reserve room for twenty calls plus independent broker IPC/prep.
    # asyncio.run owns shutdown; cancellation alone never releases a slot.
    executor=ThreadPoolExecutor(max_workers=EXECUTOR_WORKERS,thread_name_prefix='description')
    loop.set_default_executor(executor)
    return executor


def rpc(request):
    from material_description_protocol import call
    return call(request)


async def process_one(item,runtime=None,*,call=rpc,prepare=None,stopping=None,
                      parser_slots=None,runtime_factory=None,outcomes=None):
    from material_description_transport import prepare as prepare_request,ProviderRejected,InvalidResponse
    prepare=prepare or prepare_request
    if stopping is not None and stopping.is_set():return {'status':'stopped_before_claim'}
    async def claim():return await asyncio.to_thread(call,dict(item,action='next_description'))
    if parser_slots is None:claimed=await claim()
    else:
        async with parser_slots:
            if stopping is not None and stopping.is_set():return {'status':'stopped_before_claim'}
            claimed=await claim()
    if claimed.get('status') in ('complete','blocked','draining','provider_blocked','rate_limited','provider_backoff','parser_busy','structural_saved','exclusion_saved','excluded','nested_stt_pending','nested_stt_terminal_recorded'):
        return claimed
    if claimed.get('status')!='claimed':raise ContractError('description_claim_not_confirmed')
    # Server observations need neither credentials, model preparation nor a provider journal.
    if runtime_factory is not None:
        try:runtime=await runtime_factory()
        except BaseException:
            await asyncio.shield(asyncio.to_thread(call,dict(item,action='release_description_claim',claim_token=claimed['claim_token'])))
            raise
    if outcomes is not None:
        return await process_durable(item,claimed,runtime,call=call,prepare=prepare,stopping=stopping,outcomes=outcomes)
    ident=dict(item,claim_token=claimed['claim_token'])
    async def release():
        return await asyncio.to_thread(call,dict(ident,action='release_description_claim'))
    try:
        extra=({'retry_context':claimed['contract_retry_context']} if 'contract_retry_context' in claimed else {})
        invoke=await prepare(runtime,claimed['evidence'],image_url=claimed.get('image_url'),**extra)
    except BaseException:
        await asyncio.shield(release());raise
    if stopping is not None and stopping.is_set():
        await release();return {'status':'stopped_before_dispatch'}
    dispatched=await asyncio.to_thread(call,dict(ident,action='dispatch_description'))
    if dispatched.get('status') in ('capacity_busy','rate_limited','provider_backoff','draining','provider_blocked'):
        await release();return dispatched
    if dispatched.get('status')!='dispatched':raise ContractError('description_dispatch_not_confirmed')
    try:
        if stopping is not None and stopping.is_set():
            # Persisted dispatch precedes the potential call. Conservative unknown
            # accounting also handles a stop in this narrow boundary.
            raise ContractError('stopped_after_dispatch')
        result=await invoke()
    except ProviderRejected as error:
        payload=({'outcome':'rate_limited','retry_after':error.retry_after} if error.status_code==429 else
                 {'outcome':'provider_rejected','http_status':error.status_code})
        return await asyncio.to_thread(call,dict(ident,action='finish_description',**payload))
    except InvalidResponse as error:
        return await asyncio.to_thread(call,dict(ident,action='finish_description',outcome='invalid',error_type=str(error)))
    except asyncio.CancelledError:
        await asyncio.shield(asyncio.to_thread(call,dict(ident,action='finish_description',outcome='unknown')))
        raise
    except Exception:
        # The synchronous Codex HTTP thread can outlive outer cancellation.
        # Unknown outcomes retain their global slot and never auto-replay.
        return await asyncio.to_thread(call,dict(ident,action='finish_description',outcome='unknown'))
    # Unknown finish acknowledgement is NOT retried. The database is authoritative.
    return await asyncio.to_thread(call,dict(ident,action='finish_description',outcome='result',**result))


async def process_durable(item,claimed,runtime,*,call,prepare,stopping,outcomes):
    """Provider evidence is durable before IPC; replay never invokes a model."""
    from material_description_transport import ProviderRejected,InvalidResponse
    from material_description_outcomes import OutcomeJournalError
    receipt=await asyncio.to_thread(outcomes.start,item,claimed)
    ident=dict(item,claim_token=claimed['claim_token'])
    invoke=None;invoked=False
    async def mark_finished():
        proof=getattr(invoke,'local_finished',None)
        if invoked and callable(proof) and proof() is True:
            await asyncio.to_thread(receipt.mark_finished,'transport_closed')
    async def save(payload):
        await asyncio.to_thread(receipt.observe,payload,fallback=payload['outcome']=='unknown')
        return await asyncio.to_thread(outcomes.reconcile,receipt,call)
    try:
        try:
            extra=({'retry_context':claimed['contract_retry_context']} if 'contract_retry_context' in claimed else {})
            invoke=await prepare(runtime,claimed['evidence'],image_url=claimed.get('image_url'),observer=receipt.observe,transport_recorder=receipt.record_transport,**extra)
        except Exception as error:
            await save({'outcome':'not_submitted','error_type':'provider_prepare_failed',
                'diagnostic':{'phase':'preflight','error_class':type(error).__name__}})
            raise
        if stopping is not None and stopping.is_set():
            return await save({'outcome':'not_submitted','error_type':'stopped_before_dispatch'})
        try:
            dispatched=await asyncio.to_thread(call,dict(ident,action='dispatch_description'))
        except Exception:
            # Dispatch is a local DB operation, and invocation has not happened.
            # Exact reconciliation handles either committed or lost dispatch.
            await save({'outcome':'not_submitted','error_type':'dispatch_ack_missing'})
            raise
        if dispatched.get('status')!='dispatched':
            await save({'outcome':'not_submitted','error_type':'dispatch_not_started'})
            return dispatched
        await asyncio.to_thread(receipt.mark,'dispatch_confirmed')
        if stopping is not None and stopping.is_set():
            return await save({'outcome':'not_submitted','error_type':'stopped_before_invoke'})
        await asyncio.to_thread(receipt.mark,'invoke_started')
        invoked=True
        try:
            result=await invoke()
        except ProviderRejected as error:
            # Normal transport already captured richer evidence; do not replace
            # it with the exception wrapper that the async relay exposes.
            await asyncio.to_thread(receipt.observe,{'outcome':'rate_limited','retry_after':error.retry_after} if error.status_code==429 else
                {'outcome':'provider_rejected','http_status':error.status_code},fallback=True)
        except InvalidResponse as error:
            await asyncio.to_thread(receipt.observe,{'outcome':'invalid','error_type':str(error)},fallback=True)
        except asyncio.CancelledError:
            await asyncio.shield(mark_finished())
            await asyncio.shield(save({'outcome':'unknown','error_type':'worker_cancelled',
                'diagnostic':{'phase':'transport','error_class':'CancelledError'}}))
            raise
        except Exception as error:
            await asyncio.to_thread(receipt.observe,{'outcome':'unknown','error_type':'provider_outcome_unknown',
                'diagnostic':{'phase':'transport','error_class':type(error).__name__}},fallback=True)
        else:
            await asyncio.to_thread(receipt.observe,dict(outcome='result',**result))
        await mark_finished()
        return await asyncio.to_thread(outcomes.reconcile,receipt,call)
    except OutcomeJournalError:
        outcomes.failed.set();raise
    finally:
        if invoke is not None and not invoked:
            close=getattr(invoke,'close',None)
            if close is not None:await asyncio.to_thread(close)


class ManagedRuntime:
    def __init__(self,resolver=None):self.lock=asyncio.Lock();self.resolver=resolver
    async def __call__(self):
        if self.resolver is None:
            from gateway.run import _resolve_runtime_agent_kwargs_for_provider
            self.resolver=_resolve_runtime_agent_kwargs_for_provider
        async with self.lock:
            runtime=await asyncio.to_thread(self.resolver,'openai-codex',target_model=MODEL)
        # The installed gateway resolver returns credential/transport kwargs;
        # its _runtime_agent_kwargs() intentionally omits model. target_model
        # selects compatible routing, while this caller supplies the pinned
        # model in its own immutable snapshot. Unexpected explicit values still
        # fail closed, and prepare() independently verifies actual wire kwargs.
        if runtime.get('model') not in (None,MODEL) or runtime.get('provider')!='openai-codex':
            raise ContractError('description_runtime_changed')
        return dict(runtime,model=MODEL)


async def run(*,concurrency=20,parser_concurrency=4,call=rpc,prepare=None,
              runtime_factory=None,stopping=None,until_idle=False,idle_seconds=1,emit=None,outcomes=None):
    if type(concurrency) is not int or not 1<=concurrency<=20:raise ContractError('invalid_concurrency')
    if type(parser_concurrency) is not int or not 1<=parser_concurrency<=4:raise ContractError('invalid_parser_concurrency')
    stopping=stopping or asyncio.Event();runtime_factory=runtime_factory or ManagedRuntime()
    parser_slots=asyncio.Semaphore(parser_concurrency)
    active={};cooldown={};total=0;counts={};poll_at=0.0;stalled=False
    if outcomes is not None:await asyncio.to_thread(outcomes.recover)
    async def finish(done):
        nonlocal total
        for task in done:
            item=active.pop(task)
            try:result=task.result()
            except Exception as error:
                result={'status':'blocked','error_type':type(error).__name__}
                cooldown[item['message_id']]=time.monotonic()+5
            state=result.get('status','unknown');counts[state]=counts.get(state,0)+1;total+=1
            if state in ('capacity_busy','rate_limited','provider_overloaded','provider_backoff','draining','provider_blocked','parser_busy','nested_stt_pending'):
                cooldown[item['message_id']]=time.monotonic()+max(1,min(float(result.get('retry_after',1)),300))
            if emit:emit({'message_id':item['message_id'],'status':state,'error_type':result.get('error_type')})
    try:
        while not stopping.is_set():
            if outcomes is not None and outcomes.failed.is_set():
                if emit:emit({'status':'journal_failed','error_type':'outcome_journal_failed'})
                stopping.set();break
            now=time.monotonic();cooldown={mid:t for mid,t in cooldown.items() if t>now}
            capacity=effective_limit(concurrency)
            if len(active)<capacity and now>=poll_at:
                exclude=list({item['message_id'] for item in active.values()})
                exclude.extend(mid for mid in cooldown if mid not in exclude)
                exclude=exclude[:100]
                operation='reconcile' if outcomes is not None else 'list'
                failure=None
                try:
                    # A lost ACK is reconciled before the next claim can rotate
                    # its token. Proven local closure is reconciled independently
                    # from remote outcome; the broker owns the bounded retry policy.
                    if outcomes is not None:await asyncio.to_thread(outcomes.drain,call)
                    operation='list'
                    pending=await asyncio.to_thread(call,{'action':'list_descriptions','limit':capacity-len(active),'exclude':exclude})
                except Exception as error:
                    # A read-only scheduler error never cancels submitted work.
                    pending={'items':[],'retry_after':idle_seconds}
                    failure={'status':'reconciliation_pending' if operation=='reconcile' else 'scheduler_unavailable',
                             'error_type':type(error).__name__}
                    if emit:emit(failure)
                items=pending.get('items',[])
                progress=pending.get('progress',{})
                now_stalled=progress.get('queue_state')=='stalled_unknown_capacity'
                if now_stalled and not stalled:
                    if emit:emit(dict(status='queue_stalled_unknown_capacity',**progress))
                    stalled=True
                elif stalled and progress.get('free_slots',0)>0:
                    if emit:emit({'status':'queue_capacity_recovered',
                                  'meaning':'capacity_available_not_corpus_complete'})
                    stalled=False
                for item in items:
                    if stopping.is_set():break
                    if item['message_id'] in exclude:continue
                    task=asyncio.create_task(process_one(item,call=call,prepare=prepare,stopping=stopping,
                        parser_slots=parser_slots,runtime_factory=runtime_factory,outcomes=outcomes))
                    active[task]=item;exclude.append(item['message_id'])
                if not items:
                    poll_at=now+max(idle_seconds,min(float(pending.get('retry_after',idle_seconds)),300))
                    if until_idle and not active:
                        if outcomes is not None and outcomes.failed.is_set():
                            return {'status':'journal_failed','error_type':'outcome_journal_failed','steps':total,'counts':counts}
                        if failure:
                            # The count contains only receipt filenames, never
                            # private bodies and remains available on RPC failure.
                            unresolved=sum(1 for _ in outcomes.active.glob('*.json')) if outcomes is not None else 0
                            return dict(failure,unresolved_receipts=unresolved,steps=total,counts=counts)
                        if now_stalled:
                            return dict(status='queue_stalled_unknown_capacity',progress=progress,steps=total,counts=counts)
                        return {'status':'idle','steps':total,'counts':counts}
            if active:
                done,_=await asyncio.wait(active,timeout=max(0.01,min(idle_seconds,max(0,poll_at-time.monotonic()))),
                                          return_when=asyncio.FIRST_COMPLETED)
                if done:
                    await finish(done)
                    # A completed file immediately makes the slot available;
                    # slow siblings never form a batch barrier.
                    poll_at=0.0
            else:
                try:await asyncio.wait_for(stopping.wait(),timeout=max(0.01,poll_at-time.monotonic()))
                except asyncio.TimeoutError:pass
    finally:
        if active:
            done,_=await asyncio.wait(active)
            await finish(done)
    failed=outcomes is not None and outcomes.failed.is_set()
    return {'status':'journal_failed' if failed else 'stopped','steps':total,'counts':counts,
            **({'error_type':'outcome_journal_failed'} if failed else {})}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--request',type=Path,default=Path('/etc/hermes_ext-material-throughput.json'))
    parser.add_argument('--check',action='store_true');parser.add_argument('--once',action='store_true')
    parser.add_argument('--outcome-audit',action='store_true')
    args=parser.parse_args()
    if args.outcome_audit:
        from material_description_outcomes import OutcomeStore
        print(json.dumps(OutcomeStore().audit()));return
    if args.check:
        from gateway.run import _resolve_runtime_agent_kwargs_for_provider
        print(json.dumps({'status':'ready','model':MODEL,'reasoning':REASONING,'resolver_available':callable(_resolve_runtime_agent_kwargs_for_provider)}));return
    from material_acquisition import load_config
    config=load_config(args.request)
    with Path('/run/hermes_ext-description-worker/worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        async def entry():
            from material_description_outcomes import OutcomeStore
            stopping=asyncio.Event();loop=asyncio.get_running_loop()
            configure_executor(loop)
            for signum in (signal.SIGTERM,signal.SIGINT):loop.add_signal_handler(signum,stopping.set)
            return await run(concurrency=config['model_concurrency'],parser_concurrency=config['parser_concurrency'],
                stopping=stopping,until_idle=args.once,outcomes=OutcomeStore(),emit=lambda row:print(json.dumps(row),flush=True))
        print(json.dumps(asyncio.run(entry())),flush=True)


if __name__=='__main__':main()
