"""HermesExt durable Telegram ingress, using native Hermes turns and checkpoints.

The small native call sites are explicit version-checked edges, not monkeypatches.
Messages are captured before the adapter's volatile busy path. Native auth,
profile identity, pause/drain and delivery remain authoritative.
"""
from __future__ import annotations

import asyncio
import copy
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import re
import sqlite3
import time
import uuid

from hermes_ext_inbox_store import InboxStore,canonical
from hermes_ext_inbox_codec import snapshot_event,materialize_media,decode_event

logger=logging.getLogger(__name__)
_OWNER=uuid.uuid4().hex
_STORES={}
_DRIVERS={}
_CONFIG=Path('/opt/hermes_ext/inbox/config.json')


def enabled():
    try:body=json.loads(_CONFIG.read_text())
    except FileNotFoundError:return False
    return body.get('enabled') is True


def _store(home):
    directory=Path(home)/'hermes_ext-inbox'
    key=str(directory)
    if key not in _STORES:_STORES[key]=InboxStore(directory)
    return _STORES[key]


def _identity(source):
    from gateway.session_identity import identity_of
    result=identity_of(source)
    if result is None:raise RuntimeError('Durable inbox requires canonical routing identity')
    return result


def _scope(identity):
    return canonical(['telegram',identity.transport_profile,identity.runtime_profile])


def _cache_roots(identity):
    roots=[]
    for home in {identity.runtime_home,identity.authorization_home}:
        for name in ('audio','video','images','documents'):
            roots.extend((Path(home)/'cache'/name,Path(home)/(name.rstrip('s')+'_cache')))
    from gateway.platforms.base import get_audio_cache_dir,get_document_cache_dir,get_image_cache_dir,get_video_cache_dir
    roots.extend((get_audio_cache_dir(),get_document_cache_dir(),get_image_cache_dir(),get_video_cache_dir()))
    return list(dict.fromkeys(map(Path,roots)))


def _candidate(event):
    source=getattr(event,'source',None)
    return (source is not None and getattr(source.platform,'value',None)=='telegram'
            and not getattr(source,'is_bot',False) and not getattr(event,'internal',False))


def _control_or_prompt(event,session_key):
    if event.get_command():return True
    from gateway.hermes_ext_model_route import is_control_event
    if is_control_event(event):return True
    if not event.allow_gateway_control:return False
    from tools import clarify_gateway
    return clarify_gateway.get_pending_for_session(session_key,include_choice_prompts=True) is not None


def _driver(runner,adapter,source):
    identity=_identity(source);scope=_scope(identity)
    key=(id(adapter),str(identity.runtime_home),scope)
    if key not in _DRIVERS:
        _DRIVERS[key]=InboxDriver(runner,adapter,_store(identity.runtime_home),scope,
                                 identity.transport_profile,identity.runtime_profile)
    return _DRIVERS[key]


@dataclass(frozen=True)
class JobContext:
    driver: object
    job_id: str
    token: str


def _context(event):
    value=getattr(event,'_hermes_ext_inbox_context',None)
    return value if isinstance(value,JobContext) else None


async def intercept(adapter,event,session_key):
    """True means durably accepted; the old volatile path must not also run it."""
    if not enabled() or not _candidate(event) or _context(event) is not None:return False
    runner=getattr(adapter,'gateway_runner',None)
    if runner is None:return False
    with runner._profile_scope_for_source(event.source):
        if not runner._is_user_authorized_for_source(event.source):return False
    driver=_driver(runner,adapter,event.source)
    command=event.get_command()
    if command in ('stop','new','reset','clear'):
        await driver.stop(session_key)
        if command=='stop' and not runner._is_session_running(session_key):
            # Match the native /stop fallback's exact authorized chat scope so
            # a sibling turn stopped by Hermes cannot auto-revive as our job.
            with runner._profile_scope_for_source(event.source):
                runs=runner._same_chat_runs(event.source,session_key)
                for key in runner._chat_scoped_run_keys(event.source,runs):
                    if key!=session_key:await driver.stop(key)
        return False  # native command owns the actual running-agent cancellation
    if _control_or_prompt(event,session_key):return False
    identity=_identity(event.source)
    intake_error=None
    with runner._profile_scope_for_source(event.source):
        try:
            payload=await asyncio.to_thread(snapshot_event,event,blob_directory=driver.store.directory/'blobs',
                                            allowed_roots=_cache_roots(identity),identity=identity)
        except Exception as exc:
            # A rejected file is an observable failed receipt. It must never fall
            # through to the interrupting native path or pretend it was saved.
            intake_error=type(exc).__name__
            receipt=copy.copy(event);receipt.media_urls=[];receipt.media_types=[]
            receipt.media_text_inlined=[];receipt.metadata={};receipt._hermes_ext_media_origins=[]
            payload=snapshot_event(receipt,blob_directory=driver.store.directory/'blobs',
                                   allowed_roots=[],identity=identity)
    source_id=str(event.message_id or '')
    if not source_id:raise ValueError('Telegram message identity is missing')
    source_id+=':u'+str(event.platform_update_id) if event.platform_update_id is not None else ''
    related=str(event.reply_to_message_id) if event.reply_to_message_id is not None else None
    # An explicit reply is linked only inside this exact profile/session lane.
    if related:
        related=driver.find_source(session_key,related)
    job,_created=await asyncio.to_thread(driver.store.enqueue,driver.scope,session_key,source_id,payload,
                                        related_source_id=related,immutable_source=event.platform_update_id is not None)
    if intake_error and job['state']=='queued':
        driver.store.fail_unstarted(job['job_id'],driver.scope,
            checkpoint={'intake_error':intake_error,'result_text':'Входящее не удалось надёжно сохранить; обработка не начата.'},
            error_type='intake_'+intake_error)
    event._gateway_accepted=True
    driver.wake()
    return True


class InboxDriver:
    def __init__(self,runner,adapter,store,scope,transport_profile,runtime_profile):
        self.runner=runner;self.adapter=adapter;self.store=store;self.scope=scope
        self.transport_profile=transport_profile;self.runtime_profile=runtime_profile
        self.task=None;self.signal=asyncio.Event();self.preparing={};self.closed=False;self.stopping_task=None
        self.material_slots=asyncio.Semaphore(1)
        self.store.recover_owner(scope,_OWNER)

    def find_source(self,session_key,message_id):
        return self.store.find_source(self.scope,session_key,message_id)

    def wake(self):
        self.signal.set()
        if self.task is None or self.task.done():
            self.task=asyncio.create_task(self.run())
            self.adapter._background_tasks.add(self.task)
            self.task.add_done_callback(self.adapter._background_tasks.discard)

    def allowed(self,source,*,startup_resume=False):
        from agent import estop
        with self.runner._profile_scope_for_source(source):
            return (not self.closed and bool(self.adapter.is_connected)
                    and estop.get_state() is None
                    and (startup_resume or not getattr(self.runner,'_startup_restore_in_progress',False))
                    and not getattr(self.runner,'_external_drain_active',False)
                    and not getattr(self.runner,'_draining',False)
                    and not getattr(self.runner,'_restart_requested',False)
                    and self.runner._is_user_authorized_for_source(source))

    def event_for(self,job):
        from gateway.platforms.base import get_document_cache_dir
        # Profile scope must be bound by the native owning identity, not ambient env.
        from gateway.session import SessionSource
        from gateway.session_identity import restore_identity
        source=SessionSource.from_dict(job['payload']['source'])
        restore_identity(source,runner=self.runner,transport_profile=self.transport_profile)
        with self.runner._profile_scope_for_source(source):
            payload=materialize_media(job['payload'],blob_directory=self.store.directory/'blobs',
                                      target_cache_root=Path(get_document_cache_dir()))
        return decode_event(payload,runner=self.runner,expected_session_key=job['session_key'],
                            expected_transport_profile=self.transport_profile)

    async def stop(self,session_key):
        result=await asyncio.to_thread(self.store.cancel_lane,self.scope,session_key)
        jobs=self.store.list(self.scope,session_key=session_key,states=('paused','cancelled'),limit=1000,payload=True,newest=True)
        task=asyncio.create_task(self._control_stopped_materials(jobs))
        self.stopping_task=task
        self.adapter._background_tasks.add(task)
        task.add_done_callback(self.adapter._background_tasks.discard)
        self.signal.set()
        return result

    async def _control_stopped_materials(self,jobs):
        for job in jobs:
            try:
                current=self.store.get(job['job_id'],scope=self.scope)
                if current is None or current['state'] not in ('paused','cancelled'):continue
                errors=await self.recover_material_ids(current)
                current=self.store.get(job['job_id'],scope=self.scope)
                if current['state'] not in ('paused','cancelled'):continue
                errors.extend(await self.control_materials(current,'stream_pause' if current['state']=='paused' else 'stream_cancel'))
            except Exception as exc:errors=[type(exc).__name__]
            self.store.intake_checkpoint(job['job_id'],self.scope,job['revision'],
                {'material_control_errors':errors,'materials_stop_confirmed':not errors})

    async def recover_material_ids(self,job):
        """Resolve a committed local ingest after a crash without starting another one."""
        sources=job['checkpoint'].get('material_ingest_sources') or []
        if not sources:return []
        from gateway.hermes_ext_documents import call_store
        materials=list(job['checkpoint'].get('materials') or []);errors=[]
        for source in sources:
            result=await asyncio.to_thread(call_store,{**source,'action':'source_lookup'})
            if not result.get('document_id') or result.get('source_sha256')!=source['source_sha256']:
                errors.append('source_lookup_'+str(result.get('status') or 'unknown'));continue
            progress=result.get('extraction_progress') or {}
            item={'identity':{k:source[k] for k in ('bot_key','profile','chat_id','actor_tg_user_id') if k in source},
                  'document_id':result['document_id'],'source_sha256':source['source_sha256'],
                  'source_version':progress.get('source_version',result['version'])}
            materials=[old for old in materials if old['document_id']!=item['document_id']]+[item]
        self.store.intake_checkpoint(job['job_id'],self.scope,job['revision'],{'materials':materials})
        return errors

    async def control_materials(self,job,action):
        if not job['checkpoint'].get('materials'):return []
        from gateway.hermes_ext_documents import call_store
        errors=[]
        for item in job['checkpoint'].get('materials',[]):
            request={**item['identity'],'action':action,'document_id':item['document_id'],
                     'version':item['source_version'],'source_sha256':item['source_sha256'],
                     'inbox_job_id':job['job_id']}
            try:
                result=await asyncio.to_thread(call_store,request)
                if result.get('status')=='ineligible':
                    current=await asyncio.to_thread(call_store,{**item['identity'],'action':'read','document_id':item['document_id']})
                    if (current.get('status') in ('processing','queued','pending','unknown','error')
                            or (current.get('extraction_progress') or {}).get('state') in ('processing','pending','running')):
                        errors.append('stream_control_pending')
                    continue
                if result.get('status') in ('paused','resumed','cancelled','not_paused'):continue
                if result.get('status')=='stale':
                    current=await asyncio.to_thread(call_store,{**item['identity'],'action':'read','document_id':item['document_id']})
                    if current.get('source_sha256')==item['source_sha256'] and current.get('complete') is True:continue
                errors.append(str(result.get('status') or 'unknown'))
            except Exception as exc:errors.append(type(exc).__name__)
        return errors

    async def prepare_materials(self,job):
        async with self.material_slots:
            current=self.store.get(job['job_id'],scope=self.scope)
            if current is None or current['state']!='waiting_material':return
            await self._prepare_materials(current)

    async def _prepare_materials(self,job):
        """Local file work can wait independently while short text gets a native turn."""
        from gateway.hermes_ext_documents import call_store,request_for,cache_roots
        from tools.transcription_tools import _read_block_error
        result=[];failure=None;sources=list(job['checkpoint'].get('material_ingest_sources') or [])
        try:
            event=await asyncio.to_thread(self.event_for,job)
            with self.runner._profile_scope_for_source(event.source):
                roots=cache_roots()
                for i,path in enumerate(event.media_urls):
                    origins=getattr(event,'_hermes_ext_media_origins',[])
                    origin=origins[i] if i<len(origins) else None
                    if not isinstance(origin,dict) or origin.get('kind') not in ('document','photo'):continue
                    request=request_for(path,origin,roots,_read_block_error)
                    source={k:request[k] for k in ('bot_key','profile','chat_id','actor_tg_user_id','message_id','source_update_id','part_index') if k in request}
                    source['source_sha256']=job['payload']['media_manifest'][i]['sha256']
                    if source not in sources:sources.append(source)
                    self.store.intake_checkpoint(job['job_id'],self.scope,job['revision'],
                        {'material_ingest_sources':sources,'materials_stop_confirmed':False})
                    def admitted_ingest():
                        current=self.store.get(job['job_id'],scope=self.scope)
                        if current is None or current['state'] in ('paused','cancelled'):
                            return {'status':'inbox_stopped_before_ingest'}
                        return call_store(request)
                    doc=await asyncio.to_thread(admitted_ingest)
                    if doc.get('status')=='inbox_stopped_before_ingest':
                        sources.remove(source)
                        self.store.intake_checkpoint(job['job_id'],self.scope,job['revision'],{'material_ingest_sources':sources})
                        break
                    if not doc.get('document_id') or not doc.get('source_sha256'):
                        raise RuntimeError('Material intake was not confirmed')
                    if doc['source_sha256']!=source['source_sha256']:
                        raise RuntimeError('Material source changed after durable acceptance')
                    progress=doc.get('extraction_progress') or {}
                    result.append({'identity':{k:request[k] for k in ('bot_key','profile','chat_id','actor_tg_user_id') if k in request},
                                   'document_id':doc['document_id'],'source_sha256':doc['source_sha256'],
                                   'source_version':progress.get('source_version',doc['version'])})
        except Exception as exc:failure=type(exc).__name__
        current=self.store.get(job['job_id'],scope=self.scope)
        if current is None:return
        checkpoint={**current['checkpoint'],'materials':result,'material_ingest_sources':sources,'materials_prepared':True}
        if failure:checkpoint['material_intake_error']=failure
        self.store.intake_checkpoint(job['job_id'],self.scope,job['revision'],checkpoint)
        current=self.store.get(job['job_id'],scope=self.scope)
        if current['state'] in ('paused','cancelled'):
            # STOP can race the local parser's commit. Fence any newly created
            # streaming job once its id is known; do not resurrect this inbox job.
            current['checkpoint']=checkpoint
            errors=await self.control_materials(current,'stream_pause' if current['state']=='paused' else 'stream_cancel')
            if errors:self.store.intake_checkpoint(job['job_id'],self.scope,job['revision'],{'material_control_errors':errors})
            return
        self.store.reconcile(job['job_id'],scope=self.scope,state='waiting_material',checkpoint=checkpoint)
        self.signal.set()

    async def materials_ready(self,job):
        if not job['checkpoint'].get('materials_prepared'):return False
        from gateway.hermes_ext_documents import call_store
        failures=[]
        for item in job['checkpoint'].get('materials',[]):
            doc=await asyncio.to_thread(call_store,{**item['identity'],'action':'read','document_id':item['document_id']})
            if doc.get('status') in ('unknown','error'):return False
            if doc.get('source_sha256')!=item['source_sha256']:
                failures.append('source_changed');continue
            progress=doc.get('extraction_progress') or {}
            if progress.get('state')=='paused' and progress.get('inbox_job_id')==job['job_id']:
                await self.control_materials(job,'stream_resume');return False
            if progress.get('state') in ('pending','running','paused'):return False
            if doc.get('status') in ('processing','queued','pending','paused'):return False
            if doc.get('status') in ('failed','unsupported','error','unknown','missing_or_denied','cancelled'):
                failures.append(str(doc.get('error_type') or doc.get('status')))
        checkpoint={**job['checkpoint'],'materials_ready':True}
        if failures or job['checkpoint'].get('material_intake_error'):
            checkpoint['material_failures']=failures or [job['checkpoint']['material_intake_error']]
        return self.store.reconcile(job['job_id'],scope=self.scope,state='queued',checkpoint=checkpoint)

    async def execute(self,job):
        event=await asyncio.to_thread(self.event_for,job)
        if not self.allowed(event.source):return False
        key=job['session_key']
        if self.store.list(self.scope,session_key=key,states=('reconciliation_required',),limit=1):return False
        if key in self.adapter._active_sessions or self.runner._is_session_running(key):return False
        claimed=self.store.claim(job['job_id'],_OWNER)
        if claimed is None:return False
        # Only an explicit Telegram reply creates this association. No topic
        # classifier or semantic guess may redirect another saved request.
        related=self.store.related(job['job_id'],self.scope,key)
        additions=[j for j in related if j['state'] not in ('cancelled','paused','failed')]
        if additions:
            event.text=(event.text or '')+'\n\nУточнения, явно отправленные ответом к этому сообщению:\n'+ '\n'.join(
                f"[{j['source_id']}] {j['payload']['event'].get('text','')}" for j in additions)
        if job.get('related_job_id'):
            parent=self.store.get(job['related_job_id'],scope=self.scope)
            if parent and parent['session_key']==key:
                event.text=(event.text or '')+f"\n\nЯвный ответ относится к сохранённому заданию {parent['job_id']} ({parent['state']}).\n"+str(
                    parent['checkpoint'].get('result_text') or parent['payload']['event'].get('text',''))
        event._hermes_ext_inbox_context=JobContext(self,job['job_id'],claimed['claim_token'])
        await self.adapter.handle_message(event)
        task=self.adapter._session_tasks.get(key)
        if task is not None:await asyncio.shield(task)
        current=self.store.get(job['job_id'],scope=self.scope)
        if current and current['state']=='running':
            # Admission refusal or unobserved lifecycle completion is not success.
            self.store.transition(job['job_id'],claimed['claim_token'],'resume_pending',
                                  error_type='native_completion_not_observed')
        return True

    async def reconcile_native(self,job):
        checkpoint=job['checkpoint'];oid=checkpoint.get('delivery_obligation_id')
        if not oid and checkpoint.get('phase') in ('native_running','native_result'):
            recovered=native_delivery_for_job(job)
            if recovered:
                oid=recovered['obligation_id'];self.store.link_delivery(job['job_id'],oid)
        if oid:
            status=native_delivery_status(oid)
            if status=='delivered':
                if checkpoint.get('agent_failed') or checkpoint.get('material_failures'):
                    self.store.reconcile(job['job_id'],scope=self.scope,state='failed');return
                if checkpoint.get('agent_completed') is False or checkpoint.get('agent_interrupted'):
                    # This was a confirmed diagnostic/partial reply. Keep its
                    # receipt, but let a verified native checkpoint continue the
                    # unfinished work without sending the diagnostic again.
                    checkpoint={**checkpoint,'delivery_obligation_id':None,
                        'previous_deliveries':list(checkpoint.get('previous_deliveries') or [])+[oid]}
                    self.store.reconcile(job['job_id'],scope=self.scope,state='resume_pending',checkpoint=checkpoint)
                    job={**job,'state':'resume_pending','checkpoint':checkpoint}
                else:
                    self.store.reconcile(job['job_id'],scope=self.scope,state=terminal_state(checkpoint));return
            elif status in ('attempting','failed','abandoned'):self.store.mark_delivery_uncertain(job['job_id'])
            elif status is None:self.store.mark_delivery_uncertain(job['job_id'])
            # A pending final is owned by the native outbox; never re-run its model/tools.
            if status!='delivered':return
        if (checkpoint.get('phase')=='native_result' and checkpoint.get('result_text')
                and not checkpoint.get('agent_interrupted') and checkpoint.get('agent_completed') is not False):
            # The answer may already have been streamed. Preserve it for inspect;
            # absence of a receipt is not proof that a new send is safe.
            self.store.mark_delivery_uncertain(job['job_id']);return
        if checkpoint.get('phase') not in ('native_running','native_result'):
            self.store.reconcile(job['job_id'],scope=self.scope,state='queued');return
        event=await asyncio.to_thread(self.event_for,job)
        with self.runner._profile_scope_for_source(event.source):
            evidence=await asyncio.to_thread(native_resume_evidence,self.runner,event.source,job)
        if evidence['status']!='safe':
            self.apply_evidence(job,evidence);return
        entry=await self.runner.async_session_store.lookup_by_session_key(job['session_key'])
        if not entry.resume_pending:
            await self.runner.async_session_store.mark_resume_pending(job['session_key'],'restart_interrupted')
        self.runner._schedule_resume_pending_sessions()

    def apply_evidence(self,job,evidence):
        checkpoint={**job['checkpoint'],**evidence.get('checkpoint',{})}
        self.store.reconcile(job['job_id'],scope=self.scope,state=evidence['status'],checkpoint=checkpoint)
        if evidence['status'] in ('delivery_uncertain','reconciliation_required','completed','failed'):
            self.runner.session_store.clear_resume_pending(job['session_key'])

    async def tick(self):
        jobs=self.store.list(self.scope,states=('queued','waiting_material','resume_pending','delivery_pending'),limit=1000,payload=True)
        # Ready text is short transport work; file extraction is handed to its
        # own bounded local worker, never kept as the native conversational turn.
        for job in jobs:
            try:
                from gateway.session import SessionSource
                from gateway.session_identity import restore_identity
                source=SessionSource.from_dict(job['payload']['source'])
                restore_identity(source,runner=self.runner,transport_profile=self.transport_profile)
                if not self.allowed(source):continue
                with self.runner._profile_scope_for_source(source):
                    if job['state']=='waiting_material':
                        if job['checkpoint'].get('materials_prepared'):await self.materials_ready(job)
                        elif job['job_id'] not in self.preparing:
                            task=asyncio.create_task(self.prepare_materials(job));self.preparing[job['job_id']]=task
                            self.adapter._background_tasks.add(task)
                            task.add_done_callback(self.adapter._background_tasks.discard)
                            task.add_done_callback(lambda _t,key=job['job_id']:self.preparing.pop(key,None))
                    elif job['state'] in ('resume_pending','delivery_pending'):
                        await self.reconcile_native(job)
                    elif job['payload']['event'].get('media_urls') and not job['checkpoint'].get('materials_ready'):
                        claimed=self.store.claim(job['job_id'],_OWNER)
                        if claimed:self.store.transition(job['job_id'],claimed['claim_token'],'waiting_material')
                    else:
                        if await self.execute(job):break
            except Exception as exc:
                current=self.store.get(job['job_id'],scope=self.scope)
                if current and current['state']=='queued':
                    self.store.fail_unstarted(current['job_id'],self.scope,error_type=type(exc).__name__)
                elif current and current['state']=='running':
                    # Once native execution began, an exception cannot prove that
                    # external effects did not happen. Reconcile the transcript.
                    state='resume_pending' if current['checkpoint'].get('phase') else 'failed'
                    self.store.transition(current['job_id'],current['claim_token'],state,error_type=type(exc).__name__)
                elif current:
                    self.store.intake_checkpoint(current['job_id'],self.scope,current['revision'],{'local_error':type(exc).__name__})
                logger.warning('Inbox job %s needs attention: %s',job['job_id'],type(exc).__name__)
        controls=self.store.pending_controls(self.scope)
        if controls and (self.stopping_task is None or self.stopping_task.done()):
            self.stopping_task=asyncio.create_task(self._control_stopped_materials(controls))
            self.adapter._background_tasks.add(self.stopping_task)
            self.stopping_task.add_done_callback(self.adapter._background_tasks.discard)
        return len(jobs)+len(controls)

    async def run(self):
        try:
            while not self.closed:
                self.signal.clear()
                count=await self.tick()
                if not count:return
                try:await asyncio.wait_for(self.signal.wait(),timeout=2)
                except TimeoutError:pass
        except asyncio.CancelledError:raise
        except Exception:
            logger.exception('HermesExt inbox pump paused after a local error; jobs remain durable')


def native_delivery_status(obligation_id):
    from gateway.delivery_ledger import _connect
    db=_connect()
    try:
        row=db.execute('SELECT state FROM delivery_obligations WHERE obligation_id=?',(obligation_id,)).fetchone()
    finally:db.close()
    return row[0] if row else None


def matches_native_delivery(job,obligation_id,content):
    from gateway.delivery_ledger import compute_obligation_id
    candidates=[str(job['payload']['event'].get('message_id') or '')]
    token=job['checkpoint'].get('native_turn_token')
    if token:candidates.append('crash:'+token)
    return any(compute_obligation_id(job['session_key'],message_id,content)==obligation_id for message_id in candidates)


def native_delivery_for_job(job):
    from gateway.delivery_ledger import _connect
    db=_connect()
    try:
        rows=db.execute('SELECT obligation_id,state,content FROM delivery_obligations WHERE session_key=? AND created_at>=? ORDER BY created_at',
                       (job['session_key'],job.get('started_at') or job['created_at'])).fetchall()
    finally:db.close()
    for oid,state,content in rows:
        if matches_native_delivery(job,oid,content):return {'obligation_id':oid,'state':state}
    return None


def terminal_state(checkpoint):
    """A delivery receipt proves transport only, never unfinished model work."""
    return ('failed' if checkpoint.get('phase')!='native_result' or checkpoint.get('agent_failed')
            or checkpoint.get('material_failures') else 'completed')


def unconfirmed_tool_calls(history):
    """Pair raw saved rows, before native replay repairs can invent tool results."""
    pending={};unknown=[]
    for row in history:
        if row.get('role')=='assistant':
            for call in row.get('tool_calls') or []:
                if not isinstance(call,dict) or not call.get('id'):
                    unknown.append('unidentified_tool_call');continue
                if str(call['id']) in pending:unknown.append(str(call['id']))
                pending[str(call['id'])]=call
        elif row.get('role')=='tool':
            call_id=str(row.get('tool_call_id') or '')
            content=row.get('content')
            synthetic=isinstance(content,str) and (
                content.startswith('[Tool execution cancelled — ')
                or bool(re.match(r"^Error executing tool '.+': thread did not return a result",content)))
            if (row.get('effect_disposition')!='unknown' and not synthetic
                    and row.get('execution_state') not in ('unknown','pending','attempting')
                    and not interrupted_tool_result(content)):
                pending.pop(call_id,None)
    return sorted(set(unknown+list(pending)))


def interrupted_tool_result(content):
    try:
        from agent.replay_cleanup import is_interrupted_tool_result
        return is_interrupted_tool_result(content)
    except ModuleNotFoundError:
        # Standalone local contract tests do not carry the full native package.
        # The installed gateway takes the authoritative helper above.
        if not isinstance(content,str):return False
        if content.lstrip().startswith('{'):
            try:body=json.loads(content)
            except ValueError:return False
            if not isinstance(body,dict) or body.get('exit_code') in (0,None):return False
            content=body.get('output')
        return isinstance(content,str) and re.match(r'^\[(?:command|execution) interrupted\b[^\n]*\]\s*$',
                    content.rstrip().rsplit('\n',1)[-1],re.IGNORECASE) is not None


def native_resume_evidence(runner,source,job):
    """Read canonical raw SessionDB rows; never replay the original inbound text."""
    checkpoint=job['checkpoint'];store=runner.session_store
    def hold(reason,**values):
        return {'status':'reconciliation_required','checkpoint':{'resume_blocked':reason,**values}}
    entry=store.lookup_by_session_key(job['session_key'])
    if entry is None or entry.suspended:return hold('native_session_missing_or_suspended')
    expected=checkpoint.get('native_session_id')
    if not expected:return hold('native_session_checkpoint_missing')
    db=store._db_for_session_id(expected)
    if db is None:return hold('native_session_database_unavailable')
    tip=db.get_compression_tip(expected) or expected
    if entry.session_id not in (expected,tip):return hold('native_session_identity_changed')
    # load_transcript(repair_alternation=True) can heal missing tool results for
    # API replay. Such synthetic rows cannot prove an external effect completed.
    history=db.get_messages_as_conversation(tip,repair_alternation=False)
    message_id=str(job['payload']['event'].get('message_id') or '')
    matches=[i for i,row in enumerate(history) if row.get('role')=='user'
             and str(row.get('message_id') or row.get('platform_message_id') or '')==message_id]
    if not message_id or not matches:return hold('native_inbound_checkpoint_not_found')
    current=history[matches[-1]:]
    if any(row.get('role')=='user' and row.get('message_id') and str(row['message_id'])!=message_id for row in current[1:]):
        return hold('native_session_has_newer_human_turn')
    unresolved=unconfirmed_tool_calls(current)
    if unresolved:return hold('unconfirmed_tool_effect',unconfirmed_tool_call_ids=unresolved)
    # An explicitly incomplete diagnostic is not a completed answer. Saved
    # results still let the native continuation use the same checkpoint.
    if checkpoint.get('agent_completed') is not False and not checkpoint.get('agent_interrupted'):
        final=runner._crash_left_reply(history,job.get('started_at') or job['created_at'],source)
        if final is not None:
            if final:return {'status':'delivery_uncertain','checkpoint':{'result_text':final,'resume_blocked':'final_saved_delivery_unconfirmed'}}
            return {'status':terminal_state(checkpoint),'checkpoint':{'resume_blocked':None}}
    return {'status':'safe','checkpoint':{'native_checkpoint_verified':True,'native_session_id':tip}}


def checkpoint_session(event,session_id,*,turn_token=None):
    context=_context(event)
    if context is None:return
    job=context.driver.store.get(context.job_id,scope=context.driver.scope)
    context.driver.store.checkpoint(context.job_id,context.token,
        {**job['checkpoint'],'phase':'native_running','native_session_id':session_id,
         'native_turn_token':turn_token,'native_turn_started_at':time.time(),
         'agent_failed':False,'agent_interrupted':False,'agent_completed':None})


def record_result(event,result):
    context=_context(event)
    if context is None or not isinstance(result,dict):return
    job=context.driver.store.get(context.job_id,scope=context.driver.scope)
    checkpoint={**job['checkpoint'],'phase':'native_result','native_session_id':result.get('session_id') or job['checkpoint'].get('native_session_id'),
                'agent_failed':bool(result.get('failed')),'agent_interrupted':bool(result.get('interrupted')),
                'agent_completed':result.get('completed'),'result_text':str(result.get('final_response') or '')}
    context.driver.store.checkpoint(context.job_id,context.token,checkpoint)


def record_delivery(event,obligation_id,text):
    context=_context(event)
    if context is None:return
    job=context.driver.store.get(context.job_id,scope=context.driver.scope)
    if not context.driver.store.checkpoint(context.job_id,context.token,
        {**job['checkpoint'],'delivery_obligation_id':obligation_id,'result_text':text}):
        raise asyncio.CancelledError('Inbox task cancelled before final delivery')


def completion(event,outcome):
    context=_context(event)
    if context is None:return
    store=context.driver.store;job=store.get(context.job_id,scope=context.driver.scope)
    if job is None or job['state']!='running':return
    checkpoint=job['checkpoint'];value=getattr(outcome,'value',outcome)
    if checkpoint.get('delivery_obligation_id'):
        delivery=native_delivery_status(checkpoint['delivery_obligation_id'])
        if delivery!='delivered':state='delivery_pending'
        elif checkpoint.get('agent_failed') or checkpoint.get('material_failures'):state='failed'
        elif checkpoint.get('agent_completed') is False or checkpoint.get('agent_interrupted'):state='resume_pending'
        else:state=terminal_state(checkpoint)
    elif checkpoint.get('agent_failed') or checkpoint.get('material_failures'):state='failed'
    elif value=='cancelled' or checkpoint.get('agent_interrupted') or checkpoint.get('agent_completed') is False:state='resume_pending'
    elif value!='success' or checkpoint.get('agent_failed') or checkpoint.get('material_failures'):state='failed'
    elif checkpoint.get('phase')=='native_result':state='completed'
    else:state='failed'
    store.transition(context.job_id,context.token,state,checkpoint={**checkpoint,'last_processing_outcome':value},
                     error_type=None if state=='completed' else str(checkpoint.get('material_failures') or state))
    context.driver.signal.set()


def allow_final(event):
    context=_context(event)
    if context is None:return True
    job=context.driver.store.get(context.job_id,scope=context.driver.scope)
    return bool(job and job['state']=='running' and job['claim_token']==context.token)


def hold_delivery(obligation_id,state,last_error=None,*,session_key=None,created_at=None,content=None):
    """Called before native redelivery claims. Unknown outcomes remain observable, unsent."""
    for store in list(_STORES.values()):
        job=store.by_delivery(obligation_id)
        if job is None and session_key is not None and created_at is not None:
            job=store.native_job_for_delivery(session_key,created_at)
            if job is not None and (not isinstance(content,str) or not matches_native_delivery(job,obligation_id,content)):job=None
            if job is not None:store.link_delivery(job['job_id'],obligation_id)
        if not job:continue
        if job['state'] in ('cancelled','paused','delivery_uncertain'):return True
        if state=='attempting' or (state=='failed' and last_error!='send_path_degraded'):
            store.mark_delivery_uncertain(job['job_id']);return True
    return False


def attach_native_resume(runner,event,session_key):
    """Native resume owns the stored transcript; bind its outcome to the original job."""
    if not enabled() or getattr(event.source.platform,'value',None)!='telegram':return True
    adapter=runner._delivery_adapter_for(event.source)
    if adapter is None:return True
    driver=_driver(runner,adapter,event.source)
    if not driver.allowed(event.source,startup_resume=True):return False
    candidates=driver.store.list(driver.scope,session_key=session_key,limit=1000,payload=True)
    active=[j for j in candidates if j['checkpoint'].get('phase') in ('native_running','native_result')]
    if not active:return True
    job=active[-1]
    if job['state']!='resume_pending' or job['checkpoint'].get('delivery_obligation_id'):
        runner.session_store.clear_resume_pending(session_key);return False
    with runner._profile_scope_for_source(event.source):
        evidence=native_resume_evidence(runner,event.source,job)
    if evidence['status']!='safe':
        driver.apply_evidence(job,evidence);return False
    if not driver.store.reconcile(job['job_id'],scope=driver.scope,state='queued',checkpoint={**job['checkpoint'],'native_resume':True}):return False
    claimed=driver.store.claim(job['job_id'],_OWNER)
    if claimed is None:return False
    event._hermes_ext_inbox_context=JobContext(driver,job['job_id'],claimed['claim_token'])
    return True


def bind_turn_context(runner,ctx):
    if not runner._is_session_run_current(ctx.session_key,ctx.run_generation):return
    state=runner._peek_session_state(ctx.session_key)
    context=_context(state.turn.event) if state is not None else None
    if context is not None:
        ctx._hermes_ext_inbox_context=context
        checkpoint_session(ctx,ctx.session_id,turn_token=getattr(state.turn.event,'_gateway_active_turn_token',None))


async def command(runner,event):
    adapter=runner._delivery_adapter_for(event.source)
    if adapter is None:return 'Очередь недоступна: транспорт не подключён.'
    driver=_driver(runner,adapter,event.source);key=runner._session_key_for_source(event.source)
    args=event.get_command_args().strip().split()
    action=args[0].lower() if args else 'status'
    if action=='resume':
        if not driver.allowed(event.source):return 'Возобновление удержано: проверьте OFF, разрешения, транспорт и drain. Задания сохранены.'
        errors=[]
        for job in driver.store.list(driver.scope,session_key=key,states=('paused',),limit=1000,payload=True):
            errors.extend(await driver.control_materials(job,'stream_resume'))
        if errors:return 'Возобновление материалов не подтверждено: '+', '.join(errors)+'. Очередь сохранена на паузе.'
        count=driver.store.resume_lane(driver.scope,key);driver.wake()
        return f'Возобновлено сохранённых заданий: {count}. Отменённые задания не возобновляются.'
    if action=='cancel' and len(args)==2:
        job=driver.store.get(args[1],scope=driver.scope)
        if job is None or job['session_key']!=key:return 'Задание не найдено в этой беседе.'
        changed=driver.store.cancel_job(driver.scope,job['job_id'])
        if changed:
            if job['state']=='running':
                from gateway.run import _INTERRUPT_REASON_STOP
                try:
                    await runner._interrupt_and_clear_session(key,event.source,
                        interrupt_reason=_INTERRUPT_REASON_STOP,invalidation_reason='inbox_cancel_job')
                finally:await adapter.cancel_session_processing(key)
            task=asyncio.create_task(driver._control_stopped_materials([driver.store.get(job['job_id'],scope=driver.scope)]))
            adapter._background_tasks.add(task);task.add_done_callback(adapter._background_tasks.discard)
        return 'Задание отменено.' if changed else 'Задание уже завершено или отменено.'
    if action=='result' and len(args)==2:
        job=driver.store.get(args[1],scope=driver.scope)
        if job is None or job['session_key']!=key:return 'Задание не найдено в этой беседе.'
        reason=job['checkpoint'].get('resume_blocked') or job.get('error_type')
        return f"{job['job_id']}: {job['state']}"+(f"; причина: {reason}" if reason else '')+'\n'+str(job['checkpoint'].get('result_text') or 'Результат ещё не получен.')
    if action not in ('status','list'):return '/inbox status | /inbox result ID | /inbox resume | /inbox cancel ID'
    counts=driver.store.counts(driver.scope,key)
    if not counts:return 'Очередь пуста.'
    rows=[]
    for state in ('running','reconciliation_required','delivery_uncertain','resume_pending','delivery_pending','queued','waiting_material','paused'):
        rows.extend(driver.store.list(driver.scope,session_key=key,states=(state,),limit=10))
    rows=rows[:30]
    rows.extend(driver.store.list(driver.scope,session_key=key,states=('completed','failed','cancelled'),limit=max(1,40-len(rows)),newest=True))
    return 'Всего: '+', '.join(f'{state}={count}' for state,count in sorted(counts.items()))+'\n'+ '\n'.join(
        f"{row['job_id']}: {row['state']}"+(f"; {row['checkpoint']['resume_blocked']}" if row['checkpoint'].get('resume_blocked') else '') for row in rows)


def install_runner(runner):
    """Discover only currently served profile stores before native outbox recovery."""
    if not enabled():return
    from hermes_constants import get_process_hermes_home
    from hermes_cli.profiles import get_profile_dir
    homes={Path(get_process_hermes_home())}
    for name in runner.served_profile_names():
        if name not in ('default',getattr(runner,'_primary_profile_name',None)):homes.add(Path(get_profile_dir(name)))
    for home in homes:
        if not (home/'hermes_ext-inbox/inbox.sqlite3').is_file():continue
        store=_store(home)
        for scope in store.scopes():
            jobs=store.list(scope,states=('queued','waiting_material','running','resume_pending','delivery_pending','delivery_uncertain','reconciliation_required','paused','cancelled'),limit=1000,payload=True,newest=True)
            if not jobs:continue
            for job in jobs:
                try:
                    payload=job['payload'];record=payload['identity']
                    source=decode_event(payload,runner=runner,expected_session_key=job['session_key'],
                                        expected_transport_profile=record['transport_profile']).source
                    adapter=runner._delivery_adapter_for(source)
                    if adapter is not None:_driver(runner,adapter,source).wake()
                    break
                except Exception as exc:
                    logger.warning('Inbox profile recovery blocked for job %s: %s',job['job_id'],type(exc).__name__)
