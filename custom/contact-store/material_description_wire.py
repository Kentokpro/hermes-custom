"""Description-owned plain JSON transport and content-free wire evidence.

Only this request's HTTP client changes. Evidence contains hashes/counts and
allowlisted identifiers, never credentials, source text, images or headers.
"""
from __future__ import annotations
import base64
import hashlib
import json
import re
from urllib.parse import urlsplit

from material_description_contract import ContractError, MODEL, REASONING, canonical

POLICY = 'description-plain-v1'
REVISION = 'description-p0-20261118-r1'
HEX = re.compile(r'[0-9a-f]{64}\Z')
SAFE_ID = re.compile(r'[A-Za-z0-9_.:-]{1,160}\Z')
COMPRESSION_HOOK = ('agent.codex_headers', 'codex_request_compression_hooks.<locals>.compress')
ROUTE = ('chatgpt.com', '/backend-api/codex/responses')


class WireNotSubmitted(ContractError):
    """Raised by the final request hook before HTTPX can call its transport."""


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def validate_metadata(value):
    """Return an independent strict JSON value; reject private/unknown fields."""
    if not isinstance(value,dict) or value.get('phase') not in ('request','response'):
        raise ContractError('invalid_wire_metadata_phase')
    request={'phase','format','policy','revision','method','host','path','json_sha256','json_bytes',
             'wire_sha256','wire_bytes','encoding','content_length_match','model','reasoning',
             'prompt_sha256','sdk_version','images'}
    response={'phase','format','http_status','http_version','request_ids'}
    if set(value)!=(request if value['phase']=='request' else response):
        raise ContractError('invalid_wire_metadata_fields')
    if type(value['format']) is not int or value['format']!=1:
        raise ContractError('invalid_wire_metadata_version')
    if value['phase']=='request':
        fixed={'policy':POLICY,'revision':REVISION,'method':'POST','host':ROUTE[0],'path':ROUTE[1],
               'encoding':'identity','content_length_match':True,'model':MODEL,'reasoning':REASONING}
        if any(value[k]!=v or (k=='content_length_match' and type(value[k]) is not bool) for k,v in fixed.items()):
            raise ContractError('invalid_wire_request_contract')
        if any(not isinstance(value[k],str) or not HEX.fullmatch(value[k]) for k in ('json_sha256','wire_sha256','prompt_sha256')):
            raise ContractError('invalid_wire_digest')
        if any(type(value[k]) is not int or not 1<=value[k]<=100_000_000 for k in ('json_bytes','wire_bytes')):
            raise ContractError('invalid_wire_size')
        if value['json_sha256']!=value['wire_sha256'] or value['json_bytes']!=value['wire_bytes']:
            raise ContractError('wire_identity_mismatch')
        if not isinstance(value['sdk_version'],str) or not re.fullmatch(r'[A-Za-z0-9_.+-]{1,40}',value['sdk_version']):
            raise ContractError('invalid_wire_sdk')
        images=value['images']
        if not isinstance(images,list) or len(images)>32:raise ContractError('invalid_wire_images')
        for image in images:
            if not isinstance(image,dict) or set(image)!={'mime','sha256','bytes'}:
                raise ContractError('invalid_wire_image_fields')
            if not isinstance(image['mime'],str) or not re.fullmatch(r'image/[a-z0-9.+-]{1,30}',image['mime']):
                raise ContractError('invalid_wire_image_mime')
            if not isinstance(image['sha256'],str) or not HEX.fullmatch(image['sha256']):
                raise ContractError('invalid_wire_image_hash')
            if type(image['bytes']) is not int or not 1<=image['bytes']<=50_000_000:
                raise ContractError('invalid_wire_image_size')
    else:
        if type(value['http_status']) is not int or not 100<=value['http_status']<=599:
            raise ContractError('invalid_wire_http_status')
        if value['http_version'] not in ('HTTP/1.0','HTTP/1.1','HTTP/2','HTTP/3','unknown'):
            raise ContractError('invalid_wire_http_version')
        ids=value['request_ids']
        if not isinstance(ids,dict) or set(ids)-{'x-request-id','openai-request-id','cf-ray'}:
            raise ContractError('invalid_wire_request_ids')
        if any(not isinstance(v,str) or not SAFE_ID.fullmatch(v) for v in ids.values()):
            raise ContractError('unsafe_wire_request_id')
    return json.loads(canonical(value))


def _images(body):
    result=[]
    for message in body.get('input',[]):
        if not isinstance(message,dict):continue
        content=message.get('content',[])
        if not isinstance(content,list):continue
        for item in content:
            if not isinstance(item,dict) or item.get('type')!='input_image':continue
            url=item.get('image_url')
            if not isinstance(url,str) or not url.startswith('data:image/') or ';base64,' not in url:
                raise ContractError('wire_image_not_embedded')
            head,encoded=url.split(',',1)
            raw=base64.b64decode(encoded,validate=True)
            result.append({'mime':head[5:-7],'sha256':_sha(raw),'bytes':len(raw)})
    return result


class WireEvidence:
    def __init__(self,prompt,recorder=None):
        if recorder is not None and not callable(recorder):raise ContractError('invalid_wire_recorder')
        self.prompt_sha256=_sha(prompt.encode('utf-8'))
        self.recorder=recorder
        self.before=None
        self.request=None
        self.response=None
        self.not_submitted=False
        self.configured=False

    def _record(self,value):
        value=validate_metadata(value)
        if self.recorder is not None:self.recorder(value)
        return value

    def before_request(self,request):
        try:
            if self.before is not None or self.request is not None:raise ContractError('wire_second_request_blocked')
            url=urlsplit(str(request.url))
            if request.method!='POST' or (url.hostname,url.path)!=ROUTE or url.query or url.fragment:
                raise ContractError('wire_route_changed')
            if request.headers.get('content-encoding'):
                raise ContractError('wire_encoding_before_hooks')
            self.before=request.read()
        except BaseException as exc:
            self.not_submitted=True
            raise WireNotSubmitted('wire_preflight_failed') from exc

    def after_request(self,request):
        try:
            raw=request.read()
            if self.before is None or raw!=self.before:raise ContractError('wire_body_changed')
            if request.headers.get('content-encoding'):
                raise ContractError('wire_compression_not_disabled')
            if request.headers.get('content-length')!=str(len(raw)):
                raise ContractError('wire_content_length_mismatch')
            body=json.loads(raw)
            if body.get('model')!=MODEL or body.get('reasoning',{}).get('effort')!=REASONING:
                raise ContractError('wire_model_changed')
            import openai
            meta=dict(phase='request',format=1,policy=POLICY,revision=REVISION,method='POST',
                      host=ROUTE[0],path=ROUTE[1],json_sha256=_sha(self.before),json_bytes=len(self.before),
                      wire_sha256=_sha(raw),wire_bytes=len(raw),encoding='identity',content_length_match=True,
                      model=MODEL,reasoning=REASONING,prompt_sha256=self.prompt_sha256,
                      sdk_version=openai.__version__,images=_images(body))
            self.request=self._record(meta)
        except BaseException as exc:
            self.not_submitted=True
            raise WireNotSubmitted('wire_preflight_failed') from exc
        finally:
            # No input/payload copy outlives request validation.
            self.before=None

    def after_response(self,response):
        # Do not call read()/iter_bytes(): that consumes the successful SSE stream.
        ids={k:v for k in ('x-request-id','openai-request-id','cf-ray')
             if isinstance((v:=response.headers.get(k)),str) and SAFE_ID.fullmatch(v)}
        version=response.http_version
        if version not in ('HTTP/1.0','HTTP/1.1','HTTP/2','HTTP/3'):version='unknown'
        self.response=self._record(dict(phase='response',format=1,http_status=response.status_code,
                                       http_version=version,request_ids=ids))


def install_policy(leaf,evidence):
    """Modify only the owned sync leaf; retain unrelated hooks in original order."""
    import httpx
    client=getattr(leaf,'_client',None)
    if not isinstance(client,httpx.Client) or isinstance(client,httpx.AsyncClient):
        raise ContractError('description_http_client_changed')
    if evidence.configured:raise ContractError('wire_policy_already_installed')
    hooks={k:list(v) for k,v in client.event_hooks.items()}
    request_hooks=hooks.get('request',[])
    recognized=[];retained=[]
    for hook in request_hooks:
        signature=(getattr(hook,'__module__',None),getattr(hook,'__qualname__',None))
        if signature==COMPRESSION_HOOK:recognized.append(hook)
        elif signature[0]=='agent.codex_headers' and 'compress' in (signature[1] or ''):
            raise ContractError('description_unknown_compression_hook')
        else:retained.append(hook)
    if len(recognized)>1:raise ContractError('description_duplicate_compression_hook')
    # A supported client with no compression hook is already plain JSON.
    hooks['request']=[evidence.before_request,*retained,evidence.after_request]
    hooks['response']=[evidence.after_response,*hooks.get('response',[])]
    client.event_hooks=hooks
    evidence.configured=True
    return {'policy':POLICY,'compression_hooks_removed':len(recognized)}
