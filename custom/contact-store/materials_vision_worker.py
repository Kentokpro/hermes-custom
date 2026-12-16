"""One bounded image extraction using the installed Hermes auxiliary vision route."""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import signal
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parent))
from materials_protocol import MaterialError, call, download


async def process_one(item, runtime, rpc=call, prepare=None, stopping=None):
    from gateway.hermes_ext_documents import encoded_original, prepare_session_analysis
    prepare = prepare or prepare_session_analysis
    # Runtime preparation and local byte verification happen BEFORE the durable claim.
    with tempfile.TemporaryDirectory(prefix='hermes_ext-vision-') as directory:
        local=await asyncio.to_thread(download,item,directory,rpc)
        data=await asyncio.to_thread(encoded_original,local['local_path'],item['source_sha256'])
        if stopping is not None and stopping.is_set():
            return {'status':'stopped_before_claim'}
        invoke=await prepare(runtime,'text',data)
        if not callable(invoke):
            raise MaterialError('vision_transport_not_prepared')
        if stopping is not None and stopping.is_set():
            return {'status':'stopped_before_claim'}
        claim=await asyncio.to_thread(rpc,dict(item,action='claim'))
        if claim.get('status')!='claimed':
            raise MaterialError('claim_not_confirmed')
        ident=dict(item,claim_token=claim['claim_token'])
        if stopping is not None and stopping.is_set():
            return {'status':'stopped_after_claim','retry_allowed':False}
        dispatched=await asyncio.to_thread(rpc,dict(ident,action='dispatch'))
        if dispatched.get('status')!='dispatched':
            raise MaterialError('dispatch_not_confirmed')
        if stopping is not None and stopping.is_set():
            return await asyncio.to_thread(rpc,dict(ident,action='finish',outcome='unknown'))
        try:
            outcome,text,model=await invoke()
        except Exception:
            # The provider may have processed the request. Persist unknown and never retry it automatically.
            return await asyncio.to_thread(rpc,dict(ident,action='finish',outcome='unknown'))
        # A finish timeout is not retried. The authoritative DB version resolves its outcome later.
        return await asyncio.to_thread(rpc,dict(ident,action='finish',outcome=outcome,text=text,model=model))


async def run(limit):
    from gateway.run import _resolve_runtime_agent_kwargs_for_provider
    from gateway.hermes_ext_documents import verify_vision_api
    verify_vision_api()
    stopping=asyncio.Event()
    loop=asyncio.get_running_loop()
    for sig in (signal.SIGTERM,signal.SIGINT):
        loop.add_signal_handler(sig,stopping.set)
    pending=await asyncio.to_thread(call,{'action':'list_pending','limit':limit})
    items=pending.get('items',[])
    if not items:
        return {'status':'idle','processed':0}
    # Deliberately independent of manual M1 conversation selection and its state store.
    runtime=_resolve_runtime_agent_kwargs_for_provider('openai-codex',target_model='gpt-6.1-sol')
    runtime['model']='gpt-6.1-sol'
    results=[]
    for item in items:
        if stopping.is_set():
            break
        try:
            result=await process_one(item,runtime,stopping=stopping)
            results.append({'message_id':item['message_id'],'status':result['status'],'version':result.get('version')})
        except Exception as exc:
            # Do not log source content, paths, tokens or provider exceptions.
            results.append({'message_id':item['message_id'],'status':'blocked','error_type':type(exc).__name__})
            break
    return {'status':'finished','processed':len(results),'results':results}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--request',type=Path)
    parser.add_argument('--check',action='store_true')
    parser.add_argument('--limit',type=int,default=1)
    args=parser.parse_args()
    if args.check:
        from gateway.hermes_ext_documents import verify_vision_api
        from gateway.run import _resolve_runtime_agent_kwargs_for_provider
        verify_vision_api()
        print(json.dumps({'status':'ready','provider_resolver':callable(_resolve_runtime_agent_kwargs_for_provider)}))
        return
    if not 1<=args.limit<=10:
        raise ValueError('invalid_batch_limit')
    print(json.dumps(asyncio.run(run(args.limit))))


if __name__=='__main__':
    main()
