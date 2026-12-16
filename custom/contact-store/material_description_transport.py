"""Pinned Terra/medium transport, using the installed Hermes auxiliary adapter once.

prepare() may resolve/refresh credentials but never submits inference. Its
returned closure must only be called after a durable dispatch marker. The
caller owns unknown-outcome handling; there is no fallback or retry ladder.
"""
from __future__ import annotations
import asyncio
import contextvars
import json
import math
import re
import threading
import time
from types import SimpleNamespace
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from material_description_contract import ContractError,MODEL,REASONING,validate_route
from material_description_wire import WireEvidence, install_policy

ATTEMPT_TIMEOUT_SECONDS=300
_clock=time.monotonic


class ProviderRejected(Exception):
    """A confirmed HTTP refusal, safe to distinguish from an unknown outcome."""
    def __init__(self,status_code,retry_after=None):
        super().__init__('provider_rejected_'+str(status_code))
        self.status_code=status_code
        self.retry_after=retry_after


class IncompleteStream(Exception):
    """EOF without a confirmed provider terminal frame is not completion proof."""


class InvalidResponse(ContractError):
    """The provider returned a response, but it cannot be published."""


def rejected(error):
    code=getattr(error,'status_code',None)
    if code not in (401,403,429):return None
    if code!=429:return ProviderRejected(code)
    response=getattr(error,'response',None)
    headers=getattr(response,'headers',{}) or {}
    return ProviderRejected(429,retry_delay(headers))


def retry_delay(headers):
    raw=headers.get('retry-after') or headers.get('Retry-After')
    # Applies only to confirmed 429/capacity refusals, never after success.
    seconds=30.0
    if raw is not None:
        try:seconds=float(raw)
        except (TypeError,ValueError):
            try:
                when=parsedate_to_datetime(str(raw))
                if when.tzinfo is None:when=when.replace(tzinfo=timezone.utc)
                seconds=(when-datetime.now(timezone.utc)).total_seconds()
            except (TypeError,ValueError,OverflowError):seconds=30.0
    if not math.isfinite(seconds):seconds=30.0
    return max(1,seconds)

from material_description_prompt import PROMPT



def wire_efforts(kwargs):
    found=[]
    for container in (kwargs,kwargs.get('extra_body') or {}):
        if not isinstance(container,dict): continue
        value=container.get('reasoning_effort')
        if value is not None: found.append(value)
        value=container.get('reasoning')
        if isinstance(value,dict) and value.get('effort') is not None:
            found.append(value['effort'])
    return found


def verify_prepared(request,runtime):
    if not runtime.get('provider') or runtime.get('model')!=MODEL:
        raise ContractError('description_runtime_unavailable')
    validate_route(request.final_model,REASONING,request.request_provider,runtime['provider'])
    if (request.resolved_base_url or '').rstrip('/') != (runtime.get('base_url') or '').rstrip('/'):
        raise ContractError('description_endpoint_changed')
    efforts=wire_efforts(request.kwargs)
    if not efforts or any(e!=REASONING for e in efforts):
        raise ContractError('description_reasoning_not_confirmed')


def verify_retry_policy(client):
    # The actual Codex wrapper has no with_options(). Its SDK leaf is created
    # with max_retries=0; require that observed setting, never assume it.
    leaf=getattr(client,'_real_client',client)
    if getattr(leaf,'max_retries',None)!=0:
        raise ContractError('transport_retries_not_disabled')


def verify_codex_wire(client,kwargs):
    # Checked against the installed AsyncCodexAuxiliaryClient implementation.
    adapter=getattr(getattr(getattr(client,'chat',None),'completions',None),'_sync',None)
    builder=getattr(adapter,'_build_responses_kwargs',None)
    if not callable(builder):
        raise ContractError('codex_wire_inspection_unavailable')
    wire,_,_=builder(kwargs)
    if wire.get('model')!=MODEL or (wire.get('reasoning') or {}).get('effort')!=REASONING:
        raise ContractError('codex_wire_route_changed')


def _safe_identifier(value):
    return value if isinstance(value,str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}',value) else None


def _safe_param(value):
    return value if isinstance(value,str) and re.fullmatch(r'[A-Za-z0-9_.\[\]-]{1,160}',value) else None


def _error_metadata(error):
    """Only fixed diagnostic fields, never provider messages or request bodies."""
    result={}
    for target,key,clean in (('provider_code','code',_safe_identifier),
                             ('provider_error_type','type',_safe_identifier),
                             ('provider_param','param',_safe_param)):
        value=clean(_field(error,key))
        if value:result[target]=value
    return result


def _field(obj,key,default=None):
    return obj.get(key,default) if isinstance(obj,dict) else getattr(obj,key,default)


class ResponseEvidence:
    """Capture only response metadata on a request-owned SDK resource.

    Never change the stream's events or retry it. A stream failure with no
    confirmed terminal event remains unknown, even when HTTP 200 was received.
    """
    def __init__(self):
        self.entered=False
        self.terminal=None
        self.diagnostic={}
        self.retry_after=30.0
        self.started=None
        self.deadline=None
        self.event_count=0
        self.substantive_event_count=0

    def event(self,event):
        kind=_field(event,'type')
        self.event_count+=1
        self.diagnostic['event_count']=self.event_count
        safe_kind=_safe_identifier(kind)
        if safe_kind:self.diagnostic['last_event_type']=safe_kind
        delta_types={'response.output_text.delta','response.reasoning_summary_text.delta',
            'response.text.delta','response.audio.delta','response.function_call_arguments.delta',
            'response.reasoning_text.delta','response.refusal.delta'}
        item=_field(event,'item')
        substantive=(kind in delta_types and bool(_field(event,'delta'))) or (
            kind=='response.output_item.added' and 'function_call' in str(_field(item,'type') or '')
            and any(bool(_field(item,k)) for k in ('id','call_id','name','arguments')))
        if substantive:
            self.substantive_event_count+=1
            if self.started is not None:
                self.diagnostic['last_substantive_elapsed_ms']=min(86400000,max(0,int((_clock()-self.started)*1000)))
        self.diagnostic['substantive_event_count']=self.substantive_event_count
        response=_field(event,'response')
        if response is not None:
            rid=_safe_identifier(_field(response,'id'))
            if rid:self.diagnostic['response_id']=rid
            for key,value in (('response_status',_field(response,'status')),
                              ('incomplete_reason',_field(_field(response,'incomplete_details'),'reason'))):
                safe=_safe_identifier(value)
                if safe:self.diagnostic[key]=safe
        if kind in ('response.completed','response.failed','response.incomplete'):
            self.terminal=kind
            self.diagnostic['terminal_event_seen']=True
            self.diagnostic['terminal_event_type']=kind
        error=_field(event,'error') or _field(response,'error')
        self.diagnostic.update(_error_metadata(error))

    def wrap(self,resource):
        original=resource.create
        evidence=self
        def create(**kwargs):
            evidence.entered=True
            result=original(**kwargs)
            response=getattr(result,'response',None)
            headers=getattr(response,'headers',{}) or {}
            evidence.retry_after=retry_delay(headers)
            request_id=_safe_identifier(headers.get('x-request-id'))
            if request_id:evidence.diagnostic['provider_request_id']=request_id
            status=getattr(response,'status_code',None)
            if type(status) is int and 100<=status<=599:evidence.diagnostic['http_status']=status
            if hasattr(result,'output'):
                state=_field(result,'status')
                if state in ('completed','failed','incomplete'):
                    evidence.event({'type':'response.'+state,'response':result})
                return result
            class Stream:
                def __iter__(self):
                    for event in result:
                        evidence.event(event)
                        yield event
                def __getattr__(self,key):return getattr(result,key)
            return Stream()
        resource.create=create


def _diagnostic(error,evidence,started,phase='transport'):
    result=dict(evidence.diagnostic,phase=phase,elapsed_ms=min(86400000,max(0,int((_clock()-started)*1000))))
    if evidence.deadline is not None:
        result.update(deadline_seconds=ATTEMPT_TIMEOUT_SECONDS,deadline_exceeded=_clock()>=evidence.deadline)
    name=type(error).__name__
    if name.isascii() and name.isidentifier() and len(name)<=80:result['error_class']=name
    status=getattr(error,'status_code',None)
    if type(status) is int and 100<=status<=599:result['http_status']=status
    for target,value in (('provider_code',getattr(error,'code',None)),
                         ('provider_request_id',getattr(error,'request_id',None))):
        value=_safe_identifier(value)
        if value:result[target]=value
    body=getattr(error,'body',None)
    if isinstance(body,dict):
        result.update(_error_metadata(body))
        if isinstance(body.get('error'),dict):result.update(_error_metadata(body['error']))
    return result


def _confirmed_overload(error,evidence):
    # OpenAI Stream raises this exact exception from an SSE error envelope
    # before yielding that event. It is a documented capacity refusal, not
    # evidence inferred from timeout, HTTP 200 alone, or exception text.
    try:
        from openai import APIError,InternalServerError
    except ImportError:return False
    body=getattr(error,'body',None)
    sse=(type(error) is APIError and evidence.entered
            and evidence.diagnostic.get('http_status')==200
            and isinstance(body,dict) and body.get('code')=='server_is_overloaded'
            and getattr(error,'code',None)=='server_is_overloaded')
    # A typed 503 with the exact structured capacity code is another known
    # refusal. Generic 503/500 or a message merely mentioning overload is not.
    response=getattr(error,'response',None)
    http=(type(error) is InternalServerError and evidence.entered
          and getattr(error,'status_code',None)==503
          and getattr(response,'status_code',None)==503
          and isinstance(body,dict) and body.get('code')=='server_is_overloaded'
          and getattr(error,'code',None)=='server_is_overloaded')
    return sse or http


def _http_error_evidence(error):
    # Retain only a bounded diagnostic response, never request headers/body.
    body=getattr(error,'body',None)
    fields={}
    if isinstance(body,dict):
        nested=body.get('error') if isinstance(body.get('error'),dict) else body
        for key in ('code','type','param','message','detail'):
            value=nested.get(key)
            if isinstance(value,str):
                value=re.sub(r'(?i)Bearer\s+[^\s]+|sk-[A-Za-z0-9_-]+|data:[^\s]+','[redacted]',value)
                fields[key]=value[:2048]
    if isinstance(body,str):fields['message']=re.sub(r'(?i)Bearer\s+[^\s]+|sk-[A-Za-z0-9_-]+|data:[^\s]+','[redacted]',body)[:2048]
    return json.dumps({'provider_http_status':400,'provider_error':fields},ensure_ascii=False)


def _failure_payload(error,evidence,started):
    diagnostic=_diagnostic(error,evidence,started)
    refusal=rejected(error)
    if refusal is not None:
        payload={'outcome':'rate_limited' if refusal.status_code==429 else 'provider_rejected',
                 'http_status':refusal.status_code,'error_type':'provider_rejected_'+str(refusal.status_code),
                 'diagnostic':diagnostic}
        if refusal.retry_after is not None:payload['retry_after']=refusal.retry_after
        return payload
    if not evidence.entered:
        return {'outcome':'not_submitted','error_type':'transport_pre_submission_failure','diagnostic':diagnostic}
    if _confirmed_overload(error,evidence):
        response=getattr(error,'response',None)
        delay=(retry_delay(getattr(response,'headers',{}) or {})
               if getattr(error,'status_code',None)==503 else evidence.retry_after)
        return {'outcome':'provider_overloaded','error_type':'provider_overloaded',
                'retry_after':delay,'diagnostic':diagnostic}
    # Confirmed 4xx other than 408 is a terminal rejected request; do not retry
    # automatically. A 5xx or timeout can follow execution and stays uncertain.
    status=diagnostic.get('http_status')
    if evidence.terminal is not None or (status is not None and 400<=status<500 and status!=408):
        payload={'outcome':'invalid','error_type':'provider_terminal_response_invalid','diagnostic':diagnostic}
        if status==400:payload['raw_content']=_http_error_evidence(error)
        return payload
    return {'outcome':'unknown','error_type':'transport_outcome_unknown','diagnostic':diagnostic}


def _normalize_response(response,provider,*,allow_repair=False,with_proof=False,strict_contract=False):
    raw=None
    if getattr(response,'model',None)!=MODEL:
        raise InvalidResponse('returned_model_not_confirmed')
    try:
        choice=response.choices[0]
        raw=choice.message.content
        if choice.finish_reason!='stop' or not isinstance(raw,str):
            raise InvalidResponse('incomplete_model_response')
        from material_description_json import decode
        result,proof=decode(raw,allow_repair=allow_repair)
        if strict_contract:
            from material_description_contract import validate_output_shape
            validate_output_shape(result)
    except (AttributeError,IndexError,TypeError,ValueError) as error:
        if isinstance(error,InvalidResponse):raise
        raise InvalidResponse('invalid_model_response') from None
    normalized={'model':MODEL,'reasoning':REASONING,'provider':provider,'result':result}
    return (normalized,proof) if with_proof else normalized


def _prepare_owned(aux,runtime,messages,wire):
    """Use Hermes' actual resolver and wire builder, bypassing its shared cache.

    The Codex stream watchdog can close its SDK leaf on timeout. Consequently
    each concurrent description must own its leaf and HTTP connection pool.
    No global monkey-patching, SDK copy sharing a pool, fallback, or new route.
    """
    provider,model,base,key,mode=aux._resolve_task_provider_model(
        'attachment_description',runtime['provider'],MODEL,runtime.get('base_url'),runtime.get('api_key'))
    mode=runtime.get('api_mode') or mode
    if provider!='openai-codex' or model!=MODEL:
        raise ContractError('description_route_changed')
    client,final=aux.resolve_provider_client(provider,model,async_mode=True,
        explicit_base_url=base,explicit_api_key=key,api_mode=mode,main_runtime=runtime,
        task='attachment_description')
    if client is None:raise ContractError('description_runtime_unavailable')
    leaf=getattr(client,'_real_client',None)
    try:
        actual=aux._effective_provider_for_client(client,provider)
        endpoint=str(getattr(client,'base_url','') or '')
        kwargs=aux._build_call_kwargs(actual,final,messages,temperature=None,max_tokens=None,
            tools=None,timeout=ATTEMPT_TIMEOUT_SECONDS,
            extra_body=aux._get_task_extra_body('attachment_description'),
            reasoning_config={'enabled':True,'effort':REASONING},base_url=endpoint or base,
            task='attachment_description',no_progress_timeout=ATTEMPT_TIMEOUT_SECONDS)
        if kwargs.get('timeout')!=ATTEMPT_TIMEOUT_SECONDS or kwargs.get('no_progress_timeout')!=ATTEMPT_TIMEOUT_SECONDS:
            raise ContractError('description_deadline_not_confirmed')
        if not callable(getattr(aux,'aux_stream_deadline',None)):
            raise ContractError('description_deadline_context_unavailable')
        request=SimpleNamespace(client=client,final_model=final,kwargs=kwargs,
            request_provider=actual,resolved_base_url=base,resolved_api_mode=mode)
        verify_prepared(request,runtime)
        if actual!='openai-codex' or endpoint.rstrip('/')!=(runtime.get('base_url') or '').rstrip('/'):
            raise ContractError('description_endpoint_changed')
        verify_retry_policy(client)
        verify_codex_wire(client,kwargs)
        if leaf is None or not callable(getattr(leaf,'close',None)):
            raise ContractError('description_owned_client_unavailable')
        adapter=client.chat.completions._sync
        if getattr(adapter,'_client',None) is not leaf:
            raise ContractError('description_owned_client_identity_changed')
        install_policy(leaf,wire)
        return request
    except BaseException:
        if leaf is not None:leaf.close()
        raise


async def prepare(runtime,evidence,*,image_url=None,observer=None,transport_recorder=None,retry_context=None):
    from agent import auxiliary_client as aux
    if not isinstance(evidence,dict) or not evidence.get('parts'):
        raise ContractError('empty_description_evidence')
    body=json.dumps(evidence,ensure_ascii=False,allow_nan=False)
    content=[{'type':'text','text':body}]
    if image_url is not None:
        if not isinstance(image_url,str) or not image_url.startswith('data:image/'):
            raise ContractError('invalid_image_payload')
        content.append({'type':'image_url','image_url':{'url':image_url}})
    from material_description_prompt import render_prompt
    effective_prompt=render_prompt(retry_context)
    messages=[{'role':'system','content':effective_prompt},{'role':'user','content':content}]
    wire=WireEvidence(effective_prompt,transport_recorder)
    with aux.scoped_runtime_main(runtime):
        context=contextvars.copy_context()
        request=await asyncio.to_thread(context.run,_prepare_owned,aux,runtime,messages,wire)
    client=request.client
    leaf=client._real_client
    adapter=client.chat.completions._sync
    response_evidence=ResponseEvidence()
    try:response_evidence.wrap(leaf.responses)
    except BaseException:
        leaf.close()
        raise
    lock=threading.Lock()
    invoked=False
    closed=False
    called=False
    owner_task=None
    deadline=None
    started=None
    transport_closed=threading.Event()

    def close_unsubmitted():
        nonlocal closed
        with lock:
            if invoked or closed:return
            closed=True
        leaf.close()
        transport_closed.set()

    def observe(payload):
        if observer is not None:observer(payload)

    def sync_create(kwargs):
        try:
            try:
                verify_codex_wire(client,kwargs)
                if _clock()>=deadline:raise TimeoutError('description_deadline_before_submission')
                # The real adapter's stream guard reads a thread-local host deadline.
                # It shuts down this request's socket at 300s even if deltas keep
                # arriving. The owner thread alone closes file descriptors.
                with aux.aux_stream_deadline(deadline):
                    response=adapter.create(**kwargs)
                try:finish_reason=_safe_identifier(response.choices[0].finish_reason)
                except (AttributeError,IndexError,TypeError):finish_reason=None
                if finish_reason:response_evidence.diagnostic['finish_reason']=finish_reason
                if response_evidence.terminal is None:
                    raise IncompleteStream('provider_terminal_frame_missing')
                if response_evidence.terminal!='response.completed':
                    raise InvalidResponse('provider_terminal_not_complete')
            except BaseException as error:
                payload=_failure_payload(error,response_evidence,started)
                if wire.not_submitted and wire.request is None:
                    # SDK may wrap request-hook errors; a failed pre-send fsync
                    # still proves that its HTTP transport was never invoked.
                    payload={'outcome':'not_submitted','error_type':'wire_preflight_failed',
                        'diagnostic':{'phase':'preflight','error_class':type(error).__name__}}
                if isinstance(error,(IncompleteStream,InvalidResponse)):
                    payload['error_type']=('provider_terminal_frame_missing' if isinstance(error,IncompleteStream) else 'provider_terminal_not_complete')
                    payload['diagnostic']['phase']='stream'
                    try:raw=response.choices[0].message.content
                    except (UnboundLocalError,AttributeError,IndexError,TypeError):raw=None
                    if isinstance(raw,str):payload['raw_content']=raw
                observe(payload)
                refusal=rejected(error)
                if refusal is not None:raise refusal from None
                raise
            try:
                result,repair=_normalize_response(response,request.request_provider,
                    allow_repair=False,with_proof=True,strict_contract=True)
            except InvalidResponse as error:
                payload={'outcome':'invalid','error_type':str(error),
                         'diagnostic':_diagnostic(error,response_evidence,started,'parse')}
                try:raw=response.choices[0].message.content
                except (AttributeError,IndexError,TypeError):raw=None
                if isinstance(raw,str):payload['raw_content']=raw
                observe(payload)
                raise
            # Runs in the SDK owner thread BEFORE an await can lose the result.
            # A cancelled asyncio waiter cannot prevent this durable receipt.
            payload=dict(result,outcome='result',diagnostic=dict(response_evidence.diagnostic,
                phase='response',elapsed_ms=min(86400000,max(0,int((_clock()-started)*1000))),
                deadline_seconds=ATTEMPT_TIMEOUT_SECONDS,deadline_exceeded=_clock()>=deadline))
            if repair is not None:
                # Receipt.observe fsyncs the original and exact syntax proof
                # before the worker may acknowledge/store the normalized value.
                payload.update(raw_content=response.choices[0].message.content,json_repair=repair)
            observe(payload)
            return response
        finally:
            leaf.close()
            transport_closed.set()

    async def create_once(kwargs):
        nonlocal called,owner_task
        if called:raise ContractError('description_transport_replay_blocked')
        called=True
        # Shield keeps the task's completion proof truthful after outer cancellation.
        # Merely cancelling a to_thread waiter does not stop the SDK owner thread.
        owner_task=asyncio.create_task(asyncio.to_thread(sync_create,kwargs))
        return await asyncio.shield(owner_task)

    async def settle(task):
        if task is None:return
        while not task.done():
            try:await asyncio.shield(task)
            except asyncio.CancelledError:continue
            except BaseException:break
        # Consume the outcome without replacing the original timeout/cancellation.
        try:task.result()
        except BaseException:pass

    def local_finished():
        # This is proof of local completion only, never remote cancellation.
        return transport_closed.is_set() and (owner_task is None or owner_task.done())

    async def invoke_once():
        nonlocal invoked,started,deadline
        with lock:
            if invoked or closed:raise ContractError('description_transport_replay_blocked')
            invoked=True
        started=_clock();deadline=started+ATTEMPT_TIMEOUT_SECONDS
        response_evidence.started=started;response_evidence.deadline=deadline
        task=aux._relay_async_completion(client,request.kwargs,
            provider=request.request_provider,api_mode=request.resolved_api_mode,create=create_once)
        relay_task=context.run(asyncio.create_task,task)
        try:
            response=await asyncio.wait_for(asyncio.shield(relay_task),max(0,deadline-_clock()))
            if _clock()>=deadline:raise TimeoutError('description_attempt_deadline_exceeded')
        except BaseException as error:
            # Stop a relay which has not called create; never let it submit after
            # the caller has decided this attempt timed out. An already started
            # SDK thread remains shielded and must finish before return/release.
            relay_task.cancel()
            await settle(relay_task)
            await settle(owner_task)
            if not called:
                # Relay/preparation failed before the sole SDK create callback.
                observe({'outcome':'not_submitted','error_type':'relay_pre_submission_failure',
                         'diagnostic':{'phase':'preflight','error_class':type(error).__name__,
                             'deadline_seconds':ATTEMPT_TIMEOUT_SECONDS,'deadline_exceeded':_clock()>=deadline}})
                leaf.close()
                transport_closed.set()
            raise
        return _normalize_response(response,request.request_provider,allow_repair=False,strict_contract=True)
    invoke_once.close=close_unsubmitted
    invoke_once.local_finished=local_finished
    return invoke_once
