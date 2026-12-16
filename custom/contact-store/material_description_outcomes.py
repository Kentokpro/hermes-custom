"""Private, durable attempt receipts. Replay delivers evidence to PostgreSQL only.

No original input, API credential or request header is stored here. A known
response is fsynced before the worker asks the broker to commit it. A lost
broker acknowledgement never causes another provider invocation.
"""
from __future__ import annotations
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import threading
import time
import uuid

from material_description_contract import MODEL, REASONING, PIPELINE, Source, HEX, canonical

STATE = Path('/var/lib/hermes_ext-description-outcomes')
KINDS = frozenset(('result','invalid','provider_rejected','rate_limited','provider_overloaded','not_submitted','unknown'))
SAFE = re.compile(r'[A-Za-z0-9_.:-]{1,160}\Z')
IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]{0,79}\Z')


class OutcomeJournalError(RuntimeError):
    pass


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def terminal_core(value):
    return {k:v for k,v in value.items() if k not in ('raw_content','diagnostic','json_repair')}


def safe_payload(value):
    if not isinstance(value,dict) or value.get('outcome') not in KINDS:
        raise OutcomeJournalError('invalid_outcome_kind')
    allowed={'outcome','model','reasoning','provider','result','error_type','http_status','retry_after','raw_content','diagnostic','json_repair'}
    if set(value)-allowed:raise OutcomeJournalError('invalid_outcome_fields')
    value=json.loads(canonical(value))
    for key in ('model','reasoning','provider','error_type'):
        if key in value and (not isinstance(value[key],str) or not SAFE.fullmatch(value[key])):
            raise OutcomeJournalError('unsafe_outcome_metadata')
    if 'raw_content' in value and not isinstance(value['raw_content'],str):
        raise OutcomeJournalError('invalid_raw_response')
    if 'json_repair' in value:
        from material_description_json import verify
        try:
            if value['outcome']!='result':raise ValueError()
            verify(value.get('raw_content'),value.get('result'),value['json_repair'])
        except (ValueError,TypeError,KeyError,UnicodeError):
            raise OutcomeJournalError('invalid_json_repair_proof') from None
    if 'http_status' in value and (type(value['http_status']) is not int or not 100<=value['http_status']<=599):
        raise OutcomeJournalError('invalid_http_status')
    if 'retry_after' in value and (type(value['retry_after']) not in (int,float) or not math.isfinite(value['retry_after']) or value['retry_after']<1):
        raise OutcomeJournalError('invalid_retry_delay')
    diagnostic=value.get('diagnostic',{})
    if not isinstance(diagnostic,dict) or set(diagnostic)-{'phase','error_class','http_status','provider_code','provider_error_type','provider_param','provider_request_id','response_id','elapsed_ms',
            'deadline_seconds','local_attempt_finished','transport_closed','deadline_exceeded','event_count','substantive_event_count','last_event_type','last_substantive_elapsed_ms','terminal_event_seen','terminal_event_type','response_status','incomplete_reason','finish_reason'}:
        raise OutcomeJournalError('unsafe_outcome_diagnostic')
    for key,field in diagnostic.items():
        if key=='phase':valid=field in ('preflight','transport','stream','response','parse','broker')
        elif key=='error_class':valid=isinstance(field,str) and bool(IDENTIFIER.fullmatch(field))
        elif key=='http_status':valid=type(field) is int and 100<=field<=599
        elif key=='elapsed_ms':valid=type(field) is int and 0<=field<=86400000
        elif key=='deadline_seconds':valid=type(field) is int and field==300
        elif key in ('local_attempt_finished','transport_closed','deadline_exceeded','terminal_event_seen'):valid=type(field) is bool
        elif key in ('event_count','substantive_event_count'):valid=type(field) is int and 0<=field<=100000000
        elif key=='last_substantive_elapsed_ms':valid=type(field) is int and 0<=field<=86400000
        elif key=='last_event_type':valid=isinstance(field,str) and bool(SAFE.fullmatch(field))
        elif key=='provider_param':valid=isinstance(field,str) and bool(re.fullmatch(r'[A-Za-z0-9_.\[\]-]{1,160}',field))
        else:valid=isinstance(field,str) and bool(SAFE.fullmatch(field))
        if not valid:raise OutcomeJournalError('unsafe_outcome_diagnostic')
    return value


def identity(item,claimed):
    Source(item['owner'],item['peer'],item['message_id'],item['version'],item['source_sha256'],'document')
    token=claimed['claim_token']
    if str(uuid.UUID(token))!=token:raise OutcomeJournalError('invalid_claim_token')
    for key in ('request_id','input_sha256'):
        if not isinstance(claimed.get(key),str) or not HEX.fullmatch(claimed[key]):
            raise OutcomeJournalError('invalid_attempt_hash')
    for key in ('stage','part_index'):
        if type(claimed.get(key)) is not int or claimed[key]<0:raise OutcomeJournalError('invalid_attempt_position')
    return {**{k:item[k] for k in ('owner','peer','message_id','version','source_sha256')},
        **{k:claimed[k] for k in ('claim_token','request_id','input_sha256','stage','part_index')},
        'pipeline':PIPELINE,'expected_model':MODEL,'expected_reasoning':REASONING}


def private_directory(path,create=False):
    if create:path.mkdir(mode=0o700,exist_ok=True)
    info=path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)!=0o700:
        raise OutcomeJournalError('outcome_directory_permissions')
    if any(p.is_symlink() for p in (path,*path.parents)):
        raise OutcomeJournalError('outcome_directory_symlink')


def sync_directory(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:os.fsync(fd)
    finally:os.close(fd)


def read_json(path):
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)!=0o600:
            raise OutcomeJournalError('outcome_file_permissions')
        with os.fdopen(fd,'r',encoding='utf-8') as stream:
            fd=None;return json.load(stream)
    finally:
        if fd is not None:os.close(fd)


def atomic_json(path,value):
    temporary=path.parent/('.write-'+uuid.uuid4().hex)
    fd=os.open(temporary,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as stream:
            fd=None;stream.write(canonical(value));stream.flush();os.fsync(stream.fileno())
        os.replace(temporary,path);sync_directory(path.parent)
    finally:
        if fd is not None:os.close(fd)
        temporary.unlink(missing_ok=True)


class Receipt:
    def __init__(self,store,token):
        self.store=store;self.token=token;self.lock=threading.RLock()
        self.path=store.active/(token+'.json');self.archive=store.receipts/(token+'.json')

    def _read(self):
        data=read_json(self.path)
        if data.get('format')!=1 or data.get('identity',{}).get('claim_token')!=self.token:
            raise OutcomeJournalError('outcome_receipt_identity_changed')
        return data

    def _write(self,data):
        try:atomic_json(self.path,data)
        except BaseException:
            self.store.failed.set();raise

    def record_transport(self,value):
        """Persist content-free HTTP facts before send, outside terminal payload.

        The existing format-1 terminal checksum and reconciliation contract are
        unchanged. Older readers safely ignore this optional top-level field.
        """
        from material_description_wire import validate_metadata
        try:
            value=validate_metadata(value)
            phase=value['phase']
            with self.lock:
                data=self._read()
                facts=data.setdefault('transport',{})
                if phase=='response' and 'request' not in facts:
                    raise OutcomeJournalError('wire_response_without_request')
                if phase in facts:
                    if canonical(facts[phase])==canonical(value):return
                    raise OutcomeJournalError('conflicting_wire_metadata')
                facts[phase]=value
                data['updated_at']=time.time();self._write(data)
        except BaseException:
            self.store.failed.set();raise

    def mark(self,phase):
        if phase not in ('dispatch_confirmed','invoke_started'):raise OutcomeJournalError('invalid_attempt_phase')
        with self.lock:
            data=self._read();data[phase]=True;data['updated_at']=time.time();self._write(data)

    def mark_finished(self,reason):
        """Trusted worker evidence, independent of model output and remote outcome.

        transport_closed requires an exited owner thread and closed SDK leaf;
        worker_restarted requires the exclusive worker process lock at startup.
        """
        if reason not in ('transport_closed','worker_restarted'):
            raise OutcomeJournalError('invalid_local_completion_reason')
        with self.lock:
            if not self.path.exists() and self.archive.exists():return
            data=self._read()
            if not data.get('local_execution_finished'):
                data['local_execution_finished']={'reason':reason,'at':time.time()}
                data['updated_at']=time.time();self._write(data)

    def observe(self,payload,*,fallback=False):
        try:
            payload=safe_payload(payload)
            with self.lock:
                if not self.path.exists() and self.archive.exists():
                    archived=read_json(self.archive)
                    if fallback:return
                    if payload['outcome']=='unknown' or archived.get('terminal_core_sha256')==digest(terminal_core(payload)):return
                    raise OutcomeJournalError('conflicting_archived_outcome')
                data=self._read()
                if fallback and (data.get('terminal') or data.get('uncertain')):return
                known=data.get('terminal')
                if payload['outcome']=='unknown':
                    if known:return
                    data['uncertain']=payload;data.pop('uncertain_acked',None)
                elif known:
                    # The transport callback may include extra diagnostic/raw
                    # fields; a repeated worker observation cannot erase them.
                    if canonical(terminal_core(known))!=canonical(terminal_core(payload)):
                        raise OutcomeJournalError('conflicting_terminal_outcome')
                    return
                else:
                    data['terminal']=payload;data['terminal_sha256']=digest(payload)
                data['updated_at']=time.time();self._write(data)
        except BaseException:
            self.store.failed.set();raise

    def pending(self):
        with self.lock:
            if not self.path.exists():return None
            data=self._read()
            if self.archive.exists():
                saved=read_json(self.archive)
                if saved.get('identity')!=data['identity'] or saved.get('terminal_sha256')!=data.get('terminal_sha256'):
                    raise OutcomeJournalError('outcome_ack_conflict')
                self.path.unlink();sync_directory(self.store.active);return None
            payload=data.get('terminal')
            if payload is not None and data.get('terminal_sha256')!=digest(payload):
                self.store.failed.set()
                raise OutcomeJournalError('outcome_terminal_checksum_mismatch')
            if payload is None and not data.get('uncertain_acked'):payload=data.get('uncertain')
            if payload is None:return None
            safe_payload(payload)
            return data,payload

    def has_evidence(self):
        with self.lock:
            if self.archive.exists():return True
            data=self._read()
            return bool(data.get('terminal') or data.get('uncertain'))

    def acknowledge(self,data,payload,response):
        with self.lock:
            latest=self._read()
            if payload['outcome']=='unknown':
                # A late real response can arrive while unknown ACK is in flight.
                if latest.get('terminal') is None:
                    latest['uncertain_acked']=digest(payload);self._write(latest)
                return
            if latest.get('terminal_sha256')!=digest(payload):raise OutcomeJournalError('outcome_changed_during_ack')
            archive={'format':1,'identity':latest['identity'],'terminal_sha256':latest['terminal_sha256'],
                'terminal_core_sha256':digest(terminal_core(payload)),
                'outcome':payload['outcome'],'acked_at':time.time(),'broker_status':response['status'],
                'diagnostic':payload.get('diagnostic',{})}
            if latest.get('transport'):
                archive['transport']=latest['transport']
            if latest.get('local_execution_finished'):
                archive['local_execution_finished']=latest['local_execution_finished']
            # Invalid model output has no copy in parts.result. Keep its private
            # receipt for repair instead of paying to generate the same answer.
            if 'json_repair' in payload or payload['outcome']=='invalid' or (payload['outcome']=='result' and not response.get('result_preserved')):
                archive['retained_terminal']=payload
            try:
                atomic_json(self.archive,archive)
                self.path.unlink();sync_directory(self.store.active)
            except BaseException:
                self.store.failed.set();raise



def closed_incomplete_evidence(data,payload):
    """Make content-free retry proof only from a saved, locally closed receipt."""
    from material_description_contract_retry import (CLOSED_INCOMPLETE_ERRORS,
        CLOSED_INCOMPLETE_POLICY,validate_incomplete_evidence)
    if payload.get('outcome')!='invalid' or payload.get('error_type') not in CLOSED_INCOMPLETE_ERRORS:return None
    if data.get('terminal_sha256')!=digest(payload) or data.get('terminal')!=payload:return None
    diagnostic=payload.get('diagnostic',{});finished=data.get('local_execution_finished') or {}
    proof=dict(policy=CLOSED_INCOMPLETE_POLICY,identity_sha256=digest(data['identity']),
        terminal_core_sha256=digest(terminal_core(payload)),terminal_sha256=data['terminal_sha256'],
        terminal_event=diagnostic.get('terminal_event_type'),response_status=diagnostic.get('response_status'),
        http_status=diagnostic.get('http_status'),incomplete_reason=diagnostic.get('incomplete_reason'),
        terminal_event_seen=diagnostic.get('terminal_event_seen'),deadline_exceeded=diagnostic.get('deadline_exceeded'),
        local_completion_reason=finished.get('reason'),local_finished_at=finished.get('at'))
    return proof if validate_incomplete_evidence(proof,identity_sha256=digest(data['identity']),
        core_sha256=digest(terminal_core(payload))) else None


class OutcomeStore:
    def __init__(self,root=STATE):
        self.root=Path(root);private_directory(self.root)
        self.active=self.root/'active';self.receipts=self.root/'receipts'
        private_directory(self.active,create=True);private_directory(self.receipts,create=True)
        sync_directory(self.root)
        self.failed=threading.Event();self._receipts={};self.lock=threading.RLock()

    def receipt(self,token):
        if str(uuid.UUID(token))!=token:raise OutcomeJournalError('invalid_claim_token')
        with self.lock:
            if token not in self._receipts:self._receipts[token]=Receipt(self,token)
            return self._receipts[token]

    def start(self,item,claimed):
        ident=identity(item,claimed);receipt=self.receipt(ident['claim_token'])
        with receipt.lock:
            if receipt.path.exists() or receipt.archive.exists():raise OutcomeJournalError('attempt_receipt_already_exists')
            receipt._write({'format':1,'identity':ident,'prepared_at':time.time()})
        return receipt

    def reconcile(self,receipt,call):
        with receipt.lock:return self._reconcile(receipt,call)

    def _reconcile(self,receipt,call):
        pending=receipt.pending()
        if pending is None:return self._close_finished(receipt,call)
        data,payload=pending
        request=dict(data['identity'],action='reconcile_description',
            **{k:v for k,v in payload.items() if k not in ('raw_content','diagnostic','json_repair')})
        proof=closed_incomplete_evidence(data,payload)
        if proof is not None:request['contract_terminal_evidence']=proof
        response=call(request)
        if not isinstance(response,dict) or response.get('receipt_accepted') is not True:
            raise OutcomeJournalError('outcome_reconciliation_not_confirmed')
        receipt.acknowledge(data,payload,response)
        if payload['outcome']=='unknown':
            closed=self._close_finished(receipt,call)
            if closed.get('closure_accepted'):return closed
        return response

    def _close_finished(self,receipt,call):
        # A lost closure ACK retries the exact same token. It never invokes AI.
        if not receipt.path.exists():return {'status':'no_terminal_receipt'}
        data=receipt._read()
        proof=data.get('local_execution_finished')
        if (not proof or not data.get('uncertain_acked') or data.get('terminal')
                or data.get('closure_acked')):
            return {'status':'no_terminal_receipt'}
        reason=proof.get('reason')
        if reason not in ('transport_closed','worker_restarted'):
            raise OutcomeJournalError('invalid_local_completion_reason')
        response=call(dict(data['identity'],action='close_description_attempt',closure_reason=reason))
        if not isinstance(response,dict) or response.get('closure_accepted') is not True:
            raise OutcomeJournalError('local_closure_not_confirmed')
        latest=receipt._read();latest['closure_acked']=True;latest['updated_at']=time.time();receipt._write(latest)
        return response

    def recover(self):
        """Run once with the exclusive worker process lock, before dispatching."""
        for path in sorted(self.active.glob('*.json')):
            receipt=self.receipt(path.stem)
            with receipt.lock:
                data=receipt._read()
                if data.get('terminal'):continue
                if data.get('uncertain'):
                    receipt.mark_finished('worker_restarted');continue
                if data.get('invoke_started'):
                    receipt.observe({'outcome':'unknown','error_type':'worker_interrupted_after_invoke',
                        'diagnostic':{'phase':'transport','error_class':'WorkerInterrupted'}})
                    receipt.mark_finished('worker_restarted')
                else:
                    receipt.observe({'outcome':'not_submitted','error_type':'worker_interrupted_before_invoke',
                        'diagnostic':{'phase':'preflight','error_class':'WorkerInterrupted'}})

    def audit(self):
        counts={'active':0,'terminal_pending':0,'unknown':0,'prepared':0,'invoked_without_receipt':0,'locally_finished_unknown':0,'closure_pending':0}
        for path in self.active.glob('*.json'):
            data=self.receipt(path.stem)._read();counts['active']+=1
            key=('terminal_pending' if data.get('terminal') else 'unknown' if data.get('uncertain') else
                 'invoked_without_receipt' if data.get('invoke_started') else 'prepared')
            counts[key]+=1
            if data.get('uncertain') and data.get('local_execution_finished'):
                counts['locally_finished_unknown']+=1
                if not data.get('closure_acked'):counts['closure_pending']+=1
        return counts

    def drain(self,call):
        count=0
        for path in sorted(self.active.glob('*.json')):
            receipt=self.receipt(path.stem)
            with receipt.lock:
                pending=receipt.pending()
                if pending is not None:
                    self._reconcile(receipt,call);count+=1
                else:
                    response=self._close_finished(receipt,call)
                    if response.get('closure_accepted'):count+=1
        return {'status':'receipts_reconciled','count':count}
