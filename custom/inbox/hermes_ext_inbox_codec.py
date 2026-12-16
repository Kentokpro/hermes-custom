"""Private, restart-safe Telegram event snapshots for the ingress queue.

The caller admits the native event before snapshotting it. Durable JSON is read
only from the owning queue database; it is never an external deserialization API.
Native routing and authorization are checked again by the dispatching worker.
"""
from __future__ import annotations

import copy
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile

FORMAT='hermes_ext-inbox-event-v1'
MAX_MEDIA_BYTES=500*1024*1024
_FIELDS=('text','user_id','user_name','message_id','ledger_message_id','reply_anchor_override',
    'platform_update_id','media_urls','media_types','media_text_inlined','reply_to_message_id',
    'reply_to_text','reply_to_author_id','reply_to_author_name','reply_to_is_own_message',
    'prompt_response','auto_skill','channel_prompt','channel_context','allow_gateway_control','reply_expected')
_TRUST_FIELDS=frozenset({'internal','raw_message','_identity','_transport_adapter_ref',
    '_authorization_profile_home','_gateway_accepted','_notification_reply_muted',
    'role_authorized','delivered_via_upstream_relay','profile_route_rejected'})
_SECRET=re.compile(r'(^|_)(?:password|secret|api_?key|access_token|refresh_token|auth_token|authorization|bearer|cookies?)($|_)',re.I)
_BLOB=re.compile(r'(?P<digest>[0-9a-f]{64})(?P<suffix>\.[A-Za-z0-9_-]{1,16})?\Z')


def _json_copy(value):
    """Reject unsupported objects, NaN and non-string keys instead of stringifying them."""
    def check(item):
        if item is None or type(item) in (str,bool,int):return
        if isinstance(item,float):
            if not (float('-inf')<item<float('inf')):raise ValueError('Non-finite metadata number')
            return
        if isinstance(item,list):
            for child in item:check(child)
            return
        if isinstance(item,dict):
            if any(type(key) is not str for key in item):raise ValueError('Metadata keys must be strings')
            for child in item.values():check(child)
            return
        raise ValueError('Unsupported metadata value: '+type(item).__name__)
    check(value)
    return json.loads(json.dumps(value,ensure_ascii=False,allow_nan=False))


def _metadata(value):
    if not isinstance(value,dict):raise ValueError('Event metadata must be an object')
    def clean(item):
        if isinstance(item,dict):
            return {key:clean(child) for key,child in item.items()
                    if isinstance(key,str) and key not in _TRUST_FIELDS and not _SECRET.search(key)}
        if isinstance(item,list):return [clean(child) for child in item]
        return item
    # Validate keys before filtering: rejecting malformed data must not silently
    # change an update's identity or make an unsupported object look serializable.
    _json_copy(value)
    return _json_copy(clean(value))


def _safe_path(path):
    path=Path(path)
    if not path.is_absolute() or '..' in path.parts:raise ValueError('Absolute media path required')
    for item in (path,*path.parents):
        if item.is_symlink():raise ValueError('Media symlink refused')
    return path


def _private_directory(path):
    path=_safe_path(path);path.mkdir(parents=True,exist_ok=True,mode=0o700)
    info=path.stat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid():raise PermissionError('Media directory owner mismatch')
    path.chmod(0o700)
    return path


def _open_regular(path,roots,max_bytes):
    path=_safe_path(path)
    candidates=[_safe_path(root) for root in roots if path.is_relative_to(Path(root))]
    if not candidates:raise ValueError('Media path is outside the admitted cache roots')
    root=max(candidates,key=lambda p:len(p.parts));relative=path.relative_to(root)
    if not relative.parts:raise ValueError('Media must be a regular file')
    flags=os.O_RDONLY|getattr(os,'O_NOFOLLOW',0)
    directory_flags=flags|getattr(os,'O_DIRECTORY',0)
    current=os.open(root,directory_flags)
    try:
        for name in relative.parts[:-1]:
            child=os.open(name,directory_flags,dir_fd=current);os.close(current);current=child
        descriptor=os.open(relative.name,flags,dir_fd=current)
    finally:os.close(current)
    try:
        info=os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size>max_bytes:
            raise ValueError('Media must be a bounded regular file')
        return os.fdopen(descriptor,'rb'),info
    except BaseException:os.close(descriptor);raise


def _signature(info):
    return (info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)


def _copy_and_hash(source,target,limit):
    digest=hashlib.sha256();size=0
    while True:
        chunk=source.read(min(1024*1024,limit-size+1))
        if not chunk:break
        size+=len(chunk)
        if size>limit:raise ValueError('Media grew beyond the permitted size')
        digest.update(chunk);target.write(chunk)
    target.flush();os.fsync(target.fileno())
    return digest.hexdigest(),size


def _file_digest(path,roots,expected_size):
    source,before=_open_regular(path,roots,MAX_MEDIA_BYTES)
    with source:
        digest=hashlib.file_digest(source,'sha256').hexdigest()
        if _signature(before)!=_signature(os.fstat(source.fileno())):
            raise ValueError('Media changed during verification')
    if before.st_size!=expected_size:raise ValueError('Media size mismatch')
    return digest


def _sync_directory(path):
    descriptor=os.open(path,os.O_RDONLY|getattr(os,'O_DIRECTORY',0))
    try:os.fsync(descriptor)
    finally:os.close(descriptor)


def _publish(temp,target,*,digest,size):
    try:os.link(temp,target,follow_symlinks=False)
    except FileExistsError:
        if _file_digest(target,[target.parent],size)!=digest:raise ValueError('Existing media blob is corrupt')
    else:target.chmod(0o600)
    temp.unlink();_sync_directory(target.parent)


def _snapshot_media(path,blob_directory,allowed_roots):
    source,before=_open_regular(path,allowed_roots,MAX_MEDIA_BYTES)
    suffix=Path(path).suffix
    if not re.fullmatch(r'\.[A-Za-z0-9_-]{1,16}',suffix):suffix=''
    temp=None
    try:
        with source,tempfile.NamedTemporaryFile(dir=blob_directory,prefix='.copy-',delete=False) as target:
            temp=Path(target.name)
            digest,size=_copy_and_hash(source,target,MAX_MEDIA_BYTES)
            if size!=before.st_size or _signature(before)!=_signature(os.fstat(source.fileno())):
                raise ValueError('Media changed while its snapshot was copied')
        name=digest+suffix;blob=blob_directory/name
        _publish(temp,blob,digest=digest,size=size)
        return {'original_path':str(path),'blob_name':name,'sha256':digest,'size_bytes':size},str(blob)
    finally:
        if temp is not None:temp.unlink(missing_ok=True)


def _replace_paths(value,mapping):
    if isinstance(value,str):
        for old,new in sorted(mapping.items(),key=lambda pair:len(pair[0]),reverse=True):value=value.replace(old,new)
        return value
    if isinstance(value,list):return [_replace_paths(item,mapping) for item in value]
    if isinstance(value,dict):return {key:_replace_paths(item,mapping) for key,item in value.items()}
    return value


def _identity_record(source,identity):
    if identity is None:
        from gateway.session_identity import identity_of
        identity=identity_of(source)
    if isinstance(identity,dict):record={key:identity.get(key) for key in ('transport_profile','runtime_profile')}
    else:record={key:getattr(identity,key,None) for key in ('transport_profile','runtime_profile')}
    if any(not isinstance(value,str) or not value for value in record.values()):
        raise ValueError('Canonical native routing identity is required')
    return record


def snapshot_event(event,*,blob_directory,allowed_roots,identity=None):
    """Snapshot an admitted event; original event/cache files are left untouched."""
    source=event.source
    if bool(getattr(event,'internal',False)) or str(getattr(source.platform,'value',source.platform))!='telegram':
        raise ValueError('Only admitted external Telegram events use this codec')
    blobs=_private_directory(blob_directory)
    values={key:_json_copy(getattr(event,key,None)) for key in _FIELDS}
    values['message_type']=str(getattr(event.message_type,'value',event.message_type))
    if not isinstance(event.timestamp,datetime):raise ValueError('Native event timestamp required')
    values['timestamp']=event.timestamp.isoformat()
    values['metadata']=_metadata(getattr(event,'metadata',{}))
    media_manifest=[];mapping={}
    urls=values.get('media_urls') or []
    if not isinstance(urls,list) or any(not isinstance(path,str) for path in urls):raise ValueError('Invalid media paths')
    for path in urls:
        item,blob=_snapshot_media(path,blobs,allowed_roots);media_manifest.append(item);mapping[path]=blob
    values=_replace_paths(values,mapping)
    origins=_json_copy(getattr(event,'_hermes_ext_media_origins',[]))
    return {'format':FORMAT,'event':values,'source':_json_copy(source.to_dict()),
            'identity':_identity_record(source,identity),'media_manifest':media_manifest,'media_origins':origins}


def verify_media(payload,*,blob_directory):
    """Verify immutable originals independently of the dispatch/cache path remapping."""
    if payload.get('format')!=FORMAT:raise ValueError('Unsupported event snapshot')
    root=_safe_path(blob_directory)
    records=payload.get('media_manifest')
    if not isinstance(records,list):raise ValueError('Invalid media manifest')
    verified=[]
    for item in records:
        if not isinstance(item,dict):raise ValueError('Invalid media record')
        name=item.get('blob_name');size=item.get('size_bytes');digest=item.get('sha256')
        match=_BLOB.fullmatch(name) if isinstance(name,str) else None
        if (not match or match['digest']!=digest or type(size) is not int or not 0<=size<=MAX_MEDIA_BYTES
                or not isinstance(item.get('original_path'),str)):
            raise ValueError('Invalid immutable media identity')
        path=root/name
        if _file_digest(path,[root],size)!=digest:raise ValueError('Media SHA-256 mismatch')
        verified.append((item,path))
    return verified


def materialize_media(payload,*,blob_directory,target_cache_root):
    """Produce verified native-cache files for the existing document-ingest contract."""
    verified=verify_media(payload,blob_directory=blob_directory)
    admitted={str(path) for _,path in verified}|{item['original_path'] for item,_ in verified}
    native_root=_safe_path(target_cache_root)/'hermes_ext-inbox'
    admitted.update(str(native_root/item['blob_name']) for item,_ in verified)
    urls=payload.get('event',{}).get('media_urls') or []
    if any(path not in admitted for path in urls):raise ValueError('Event references unmanifested media')
    root=_private_directory(target_cache_root)
    cache=_private_directory(root/'hermes_ext-inbox')
    copied=copy.deepcopy(payload);mapping={}
    for item,source in verified:
        target=cache/item['blob_name'];temp=None
        try:
            with source.open('rb') as stream,tempfile.NamedTemporaryFile(dir=cache,prefix='.copy-',delete=False) as output:
                temp=Path(output.name);digest,size=_copy_and_hash(stream,output,MAX_MEDIA_BYTES)
            if digest!=item['sha256'] or size!=item['size_bytes']:raise ValueError('Media changed during materialization')
            _publish(temp,target,digest=digest,size=size)
        finally:
            if temp is not None:temp.unlink(missing_ok=True)
        mapping[str(source)]=str(target)
        mapping[item['original_path']]=str(target)
    copied['event']=_replace_paths(copied['event'],mapping)
    copied['media_origins']=_replace_paths(copied['media_origins'],mapping)
    return copied


def _native():
    from gateway.platforms.event import MessageEvent,MessageType
    from gateway.session import SessionSource
    from gateway.session_identity import restore_identity
    return MessageEvent,MessageType,SessionSource,restore_identity


def decode_event(payload,*,runner,expected_session_key,expected_transport_profile):
    """Restore private queue JSON; the worker must re-run native authorization."""
    if payload.get('format')!=FORMAT:raise ValueError('Unsupported event snapshot')
    record=payload.get('identity',{})
    if record.get('transport_profile')!=expected_transport_profile:
        raise ValueError('Transport profile mismatch')
    Event,Type,Source,restore=_native()
    source=Source.from_dict(_json_copy(payload['source']))
    if str(getattr(source.platform,'value',source.platform))!='telegram':raise ValueError('Platform mismatch')
    identity=restore(source,runner=runner,transport_profile=expected_transport_profile)
    runtime=getattr(identity,'runtime_profile',None)
    if identity is None and not bool(getattr(runner.config,'multiplex_profiles',False)):
        runtime=getattr(runner,'_primary_profile_name',None) or 'default'
    if runtime!=record.get('runtime_profile'):raise ValueError('Runtime profile mismatch')
    if runner._session_key_for_source(source)!=expected_session_key:raise ValueError('Restored session key mismatch')
    raw=_json_copy(payload['event'])
    unexpected=set(raw)-set(_FIELDS)-{'message_type','timestamp','metadata'}
    if unexpected:raise ValueError('Unexpected event field')
    values={key:raw.get(key) for key in _FIELDS}
    values.update(message_type=Type(raw['message_type']),source=source,
                  timestamp=datetime.fromisoformat(raw['timestamp']),metadata=_metadata(raw.get('metadata',{})),internal=False)
    event=Event(**values)
    event._hermes_ext_media_origins=_json_copy(payload.get('media_origins',[]))
    return event
