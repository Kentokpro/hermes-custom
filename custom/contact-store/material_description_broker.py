"""Candidate description broker: authorize -> read -> fenced claim -> commit.

All reads are scoped using the installed original broker's source()/Originals().
Long extraction is outside a DB transaction. No client can select a path or
assert coverage/source completeness. No inference is performed by this service.
"""
from __future__ import annotations

from functools import partial
from contextlib import contextmanager
import threading
import json
from material_description_contract import ContractError,canonical
import material_description_store as store
import material_description_attempts as attempts
from material_description_reader import isolated
from materials_broker import source,provenance,Originals
from materials_protocol import MaterialError

PARSER_SLOT_BASE=730303200


class ParserBusy(Exception):pass


class Broker:
    @property
    def model_concurrency(self):
        from material_description_burst import effective_limit
        return effective_limit(self._model_concurrency)

    def __init__(self,connect,*,originals=None,reader=None,parser_concurrency=4,model_concurrency=20):
        if type(parser_concurrency) is not int or not 1<=parser_concurrency<=4:
            raise ContractError('invalid_parser_concurrency')
        if type(model_concurrency) is not int or not 1<=model_concurrency<=20:
            raise ContractError('invalid_model_concurrency')
        self.connect=connect
        self.parser_concurrency=parser_concurrency
        self._model_concurrency=model_concurrency
        self.reader_slots=threading.BoundedSemaphore(parser_concurrency)
        self.originals=originals or Originals()
        self.reader=reader or partial(isolated,python_executable='/opt/hermes_ext/document-parser/.venv/bin/python')

    @contextmanager
    def parser_slot(self):
        # Session locks survive commits and fence duplicate broker processes.
        # No transaction remains open while the isolated parser reads a file.
        with self.reader_slots,self.connect() as db:
            owned=None
            for slot in range(self.parser_concurrency):
                if db.execute('SELECT pg_try_advisory_lock(%s)',(PARSER_SLOT_BASE+slot,)).fetchone()[0]:
                    owned=PARSER_SLOT_BASE+slot;break
            db.commit()
            if owned is None:raise ParserBusy()
            try:yield
            finally:
                db.rollback()
                db.execute('SELECT pg_advisory_unlock(%s)',(owned,));db.commit()

    def next(self,request):
        with self.connect() as db:
            if not store.maintenance_open(db):return {'status':'draining'}
            row=source(db,request)
            import material_description_length_policy as length_policy
            planned=length_policy.plan(db,row) or store.plan(db,row)
            import material_description_contract_retry as contract_retry
            if planned['status']=='publish':
                from material_nested_stt_store import publication_ready
                if not publication_ready(db,row):return store.block(db,row,'nested_stt_unresolved')
                with self.originals.open(row):
                    return store.publish(db,row)
            if planned['status']=='blocked':
                return planned
            limited=contract_retry.before_claim(db,row,planned['job']) if planned.get('job') else None
            if limited:return limited
            if planned['status']=='read':
                import material_description_text_batch as text_batch
                reader_row=text_batch.source_for_read(db,row,planned['job'])
            else:reader_row=row
        # The parser may take seconds; it must not keep the message locked.
        try:
            with self.parser_slot(),self.originals.open(row):
                page=(planned['page'] if planned['status'] in ('merge','length_correction') else
                      self.reader(reader_row,row['original_path'],planned['job']['cursor']))
            if planned['status']=='read':
                from material_nested_stt_broker import resolve
                page,early=resolve(self,request,reader_row,planned['job'],page)
                if early is not None:return early
        except ParserBusy:
            return {'status':'parser_busy','retry_after':1}
        except (ContractError,MaterialError) as error:
            with self.connect() as db:
                current=source(db,request)
                if current['source_sha256']!=row['source_sha256']:
                    raise ContractError('source_changed')
                return store.block(db,current,str(error))
        # Permission, current source, immutable original and progress are checked
        # again after extraction. Stale reader output cannot dispatch inference.
        with self.connect() as db:
            if not store.maintenance_open(db):return {'status':'draining'}
            current=source(db,request)
            with self.originals.open(current):
                if current['source_sha256']!=row['source_sha256']:
                    raise ContractError('source_changed')
                if planned['status']=='length_correction':
                    claimed=length_policy.claim(db,current,planned['job'],page)
                else:
                    import material_description_rejection_repair as rejection
                    import material_description_p0_replay as p0_http
                    import material_description_contract_retry as contract_retry
                    contract_allowed=contract_retry.allows_claim(db,current,planned['job'])
                    p0_allowed=True if contract_allowed else p0_http.guard_claim(db,current,planned['job'])
                    if p0_allowed is False or (p0_allowed is None and not rejection.guard_claim(db,current,planned['job'])):
                        return store.block(db,current,'diagnostic_replay_budget_exhausted')
                    from material_nested_stt_store import record_terminal
                    recorded=record_terminal(db,current,planned['job'],page)
                    if recorded is not None:return recorded
                    import material_description_structural as structural
                    import material_element_exclusion
                    excluded=material_element_exclusion.record_before_claim(db,current,planned['job'],page)
                    if excluded is not None:return excluded
                    import material_description_text_batch as text_batch
                    recorded=(None if text_batch.exact_saved_page(db,current,planned['job'],page) else
                              structural.record_before_claim(db,current,planned['job'],page))
                    if recorded is not None:return recorded
                    claimed=store.claim(db,current,planned['job'],page)
                retry_context=contract_retry.feedback(db,current,planned['job'])
        evidence={k:page[k] for k in ('parts','coverage','source_complete','allow_metadata_only','stage')}
        response=dict(claimed,source=provenance(row),evidence=evidence,
                    image_url=page.get('image_url'),input_sha256=page['input_sha256'])
        if retry_context is not None:response['contract_retry_context']=retry_context
        return response

    def readonly_source(self,db,request):
        # No message row lock: memory may already hold dialog_source_versions
        # and a concurrent publisher locks message -> source version.
        from materials_protocol import identity,MaterialError
        owner,peer,mid,version=identity(request)
        values=db.execute('''SELECT a.message_id,a.version,a.source_sha256,a.original_path,a.size_bytes,
          a.status,a.parts,a.error_type,a.method,a.source_id,a.kind,a.file_name,a.mime_type,
          m.owner_tg_user_id,m.peer_tg_user_id,m.tg_message_id,m.sent_at
          FROM public.hermes_ext_contact_materials a JOIN public.conversation_messages m ON m.id=a.message_id
          JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
          WHERE a.message_id=%s AND a.version=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
            AND c.history_enabled AND c.policy='draft_only' AND a.kind=m.media_type
            AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)''',
            (mid,version,owner,peer)).fetchone()
        if values is None:raise MaterialError('missing_stale_or_denied')
        names=('message_id','version','source_sha256','original_path','size_bytes','status','parts','error_type','method',
               'source_id','kind','file_name','mime_type','owner','peer','telegram_message_id','sent_at')
        row=dict(zip(names,values))
        if request.get('source_sha256',row['source_sha256'])!=row['source_sha256']:raise MaterialError('source_changed')
        return row

    def verify_original(self,request):
        with self.connect() as db:row=self.readonly_source(db,request)
        with self.originals.open(row):pass
        with self.connect() as db:
            current=self.readonly_source(db,request)
            if current!=row:raise ContractError('source_changed')
        return dict(provenance(current),status='ok',original_verified=True)

    def reconcile_source(self,db,request):
        from materials_protocol import identity
        owner,peer,mid,version=identity(request)
        # Match the normal message -> job -> part lock order. RLS and contact
        # consent remain authoritative even for a historical terminal receipt.
        locked=db.execute('''SELECT m.id FROM public.conversation_messages m
          JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
          WHERE m.id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
            AND c.history_enabled AND c.policy='draft_only' FOR UPDATE OF m''',(mid,owner,peer)).fetchone()
        if not locked:raise ContractError('receipt_source_missing_or_denied')
        value=db.execute('''SELECT a.source_sha256,a.kind,a.method,
          NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)
          FROM public.hermes_ext_contact_materials a JOIN public.conversation_messages m ON m.id=a.message_id
          WHERE a.message_id=%s AND a.version=%s AND a.kind=m.media_type''',(mid,version)).fetchone()
        if value is None or value[0]!=request.get('source_sha256'):raise ContractError('receipt_source_identity_changed')
        return dict(owner=owner,peer=peer,message_id=mid,version=version,source_sha256=value[0],kind=value[1],method=value[2]),value[3]

    def fragment(self,request):
        with self.connect() as db:row=self.readonly_source(db,request)
        with self.parser_slot(),self.originals.open(row):
            page=self.reader(row,row['original_path'],request.get('cursor'))
        from material_nested_stt_broker import replay_readonly
        page=replay_readonly(self,row,request.get('cursor'),page)
        with self.connect() as db:
            current=self.readonly_source(db,request)
            if current!=row:raise ContractError('source_changed')
        return dict(page,status='ok',source=provenance(current),content_kind='original_fragment')

    def repair(self,request):
        import material_description_completion as completion
        with self.connect() as db:
            row=source(db,request)
            with self.originals.open(row):
                return (completion.repair_technical(db,row,request.get('receipt'))
                        if request.get('action')=='repair_invalid_description' else completion.repair_partial(db,row))

    def repair_structural(self,request):
        import material_description_structural as structural
        if type(request.get('apply',False)) is not bool:
            raise ContractError('invalid_structural_apply')
        with self.connect() as db:
            row=source(db,request)
            snapshot=structural.structural_snapshot(db,row,request.get('receipt'))
            if snapshot['status']!='structural_probe':return snapshot
        with self.parser_slot(),self.originals.open(row):
            page=self.reader(row,row['original_path'],snapshot['cursor'])
        with self.connect() as db:
            current=source(db,request)
            if current!=row:raise ContractError('source_changed')
            with self.originals.open(current):
                return structural.repair_structural(db,current,snapshot,page,request.get('receipt'),apply=request.get('apply',False))

    def repair_json(self,request):
        import material_description_json_repair as json_repair
        if type(request.get('apply',False)) is not bool:
            raise ContractError('invalid_json_repair_apply')
        with self.connect() as db:
            row=source(db,request)
            with self.originals.open(row):
                return json_repair.repair(db,row,request.get('receipt'),
                    apply=request.get('apply',False),
                    expected_repair_sha256=request.get('expected_repair_sha256'))

    def repair_p0_http(self,request):
        import material_description_p0_replay as p0_http
        if type(request.get('apply',False)) is not bool:
            raise ContractError('invalid_p0_http_apply')
        with self.connect() as db:
            row=source(db,request)
            with self.originals.open(row):
                return p0_http.repair(db,row,request.get('receipt'),request.get('cohort'),
                    apply=request.get('apply',False),
                    expected_repair_sha256=request.get('expected_repair_sha256'))

    def repair_length(self,request):
        import material_description_length_policy as length_policy
        with self.connect() as db:
            row=source(db,request)
            with self.originals.open(row):
                return length_policy.repair(db,row,request.get('receipt'),
                    apply=request.get('apply',False),
                    expected_repair_sha256=request.get('expected_repair_sha256'))

    def repair_rejected(self,request):
        import material_description_rejection_repair as rejection
        if type(request.get('apply',False)) is not bool:
            raise ContractError('invalid_rejection_apply')
        with self.connect() as db:
            row=source(db,request)
            with self.originals.open(row):
                return rejection.repair(db,row,request.get('receipt'),apply=request.get('apply',False))

    def repair_reader(self,request):
        import material_description_completion as completion
        with self.connect() as db:
            row=source(db,request)
            planned=completion.reader_snapshot(db,row)
            if planned['status']!='reader_probe':return planned
        with self.parser_slot(),self.originals.open(row):
            page=self.reader(row,row['original_path'],planned['job']['cursor'])
        with self.connect() as db:
            current=source(db,request)
            if current!=row:raise ContractError('source_changed')
            with self.originals.open(current):
                return completion.repair_reader(db,current,planned['job'],page)

    def health(self,db):
        from stt_empty_policy import schema_available
        if not schema_available(db):raise ContractError('stt_quality_schema_missing')
        import material_description_contract_retry as contract_retry
        if not contract_retry.available(db):raise ContractError('description_contract_retry_schema_missing')
        for name in ('hermes_ext_material_binary_exclusions','hermes_ext_material_description_legacy_recoveries'):
            if db.execute('SELECT to_regclass(%s)',('public.'+name,)).fetchone()[0] is None:
                raise ContractError('description_legacy_recovery_schema_missing')
        for name in ('hermes_ext_material_element_exclusions','hermes_ext_nested_stt_members','hermes_ext_photo_recovery_requests'):
            if db.execute('SELECT to_regclass(%s)',('public.'+name,)).fetchone()[0] is None:
                raise ContractError('description_media_finish_schema_missing')
        import material_description_resilience as resilience
        if any(db.execute('SELECT to_regclass(%s)',('public.'+name,)).fetchone()[0] is None for name in resilience.TABLES):
            raise ContractError('description_resilience_schema_missing')
        if any(db.execute('SELECT to_regclass(%s)',('public.'+name,)).fetchone()[0] is None for name in
               ('hermes_ext_material_description_repairs','hermes_ext_material_description_reader_repairs')):
            raise ContractError('description_completion_schema_missing')
        if db.execute("SELECT to_regclass('public.hermes_ext_material_description_rejection_repairs')").fetchone()[0] is None:
            raise ContractError('description_rejection_repair_schema_missing')
        if db.execute("SELECT to_regclass('public.hermes_ext_material_description_json_repairs')").fetchone()[0] is None:
            raise ContractError('description_json_repair_schema_missing')
        if attempts.inspect_schema(db)['state']!='installed':raise ContractError('description_attempt_schema_missing')
        names=['jobs','parts','scheduler','slots','backfill_scopes']
        if any(db.execute('SELECT to_regclass(%s)',('public.hermes_ext_material_description_'+name,)).fetchone()[0] is None for name in names):
            raise ContractError('description_schema_missing')
        retry,blocked=db.execute('SELECT provider_retry_after,provider_blocked_reason FROM public.hermes_ext_material_description_scheduler WHERE singleton').fetchone()
        p0_ready=all(db.execute('SELECT to_regclass(%s)',('public.'+name,)).fetchone()[0] is not None for name in
                     ('hermes_ext_material_description_p0_replays','hermes_ext_material_description_length_corrections','hermes_ext_stt_empty_exclusions'))
        return dict(status='ok',model=store.MODEL,reasoning=store.REASONING,pipeline=store.PIPELINE,
                    description_p0=1 if p0_ready else 0,length_correction=1 if p0_ready else 0,http400_plain_replay=2 if p0_ready else 0,
                    contract_retries=3,contract_max_requests=4,strict_output_contract=1,
                    legacy_contract_recovery=1,binary_exclusion=1,format_registry=1,pdf_white_tile_skip=1,
                    element_exclusion=1,nested_stt=1,photo_recovery=1,text_batch=1,empty_xlsx_batch=1,photo_source_inspection=1,merge_batch=1,
                    stt_text_quality=1,stt_quality_repair=1,
                    outcome_reconciliation=1,completion_policy='recognized-content-v1',
                    attempt_recovery=2,attempt_timeout_seconds=300,attempt_deadline_seconds=300,
                    description_repair=1,technical_metadata_repair=1,reader_resume=1,structural_auto=2,rejection_diagnostic_replay=1,json_response_repair=1,
                    max_model_calls=self.model_concurrency,parser_concurrency=self.parser_concurrency,
                    occupied_model_slots=store.active_models(db),
                    provider_retry_after=str(retry) if retry else None,provider_blocked_reason=blocked)

    def status(self,db):
        result=self.health(db)
        result['progress']=store.queue_progress(db,self.model_concurrency)
        import material_description_resilience as resilience
        result['resilience']=resilience.status(db)
        result['attempts']=attempts.status(db)
        for table,key in [('jobs','jobs'),('parts','parts')]:
            result[key]=dict(db.execute('SELECT state,count(*) FROM public.hermes_ext_material_description_'+table+' GROUP BY state'))
        result['errors']=[dict(error_type=reason,count=count) for reason,count in db.execute(
            'SELECT error_type,count(*) FROM public.hermes_ext_material_description_jobs WHERE error_type IS NOT NULL GROUP BY error_type')]
        return result

    def handle(self,request):
        try:
            return self._handle(request)
        except ContractError as error:
            return {'status':'error','error_type':str(error)}
        except ParserBusy:
            return {'status':'parser_busy','retry_after':1}

    def _handle(self,request):
        action=request.get('action') if isinstance(request,dict) else None
        if action=='next_description':
            return self.next(request)
        if action=='read_fragment':
            return self.fragment(request)
        if action=='verify_original':return self.verify_original(request)
        if action in ('repair_description','repair_invalid_description'):return self.repair(request)
        if action=='repair_structural_description':return self.repair_structural(request)
        if action=='repair_json_description':return self.repair_json(request)
        if action=='repair_length_description':return self.repair_length(request)
        if action=='repair_p0_http_description':return self.repair_p0_http(request)
        if action=='repair_rejected_description':return self.repair_rejected(request)
        if action=='repair_reader_description':return self.repair_reader(request)
        if action=='stt_quality_repair':
            from material_stt_quality_repair import broker_request
            return broker_request(self,request)
        if action=='inspect_photo_source':
            from photo_source_inspection import broker_request
            return broker_request(self,request)
        if action=='repair_photo_acquisition':
            from photo_recovery import broker_request
            return broker_request(self,request)
        if action=='repair_legacy_contract_description':
            from material_description_legacy_broker import repair_legacy_contract
            return repair_legacy_contract(self,request)
        if action=='exclude_binary_description':
            from material_description_legacy_broker import exclude_binary
            return exclude_binary(self,request)
        with self.connect() as db:
            if action=='close_description_attempt':
                return attempts.close(db,request)
            if action=='reconcile_description':
                archived=attempts.closed_receipt(db,request)
                if archived.get('receipt_accepted') and not archived.get('may_apply'):return archived
                row,current=self.reconcile_source(db,request)
                import material_description_legacy_recovery as legacy_recovery
                historical=legacy_recovery.historical_receipt(db,request)
                if historical:return historical
                import material_description_contract_retry as contract_retry
                historical=contract_retry.historical_receipt(db,request)
                if historical:return historical
                import material_description_length_policy as length_policy
                historical=length_policy.historical_receipt(db,request)
                if historical:return historical
                import material_description_p0_replay as p0_http
                historical=p0_http.historical_receipt(db,request)
                if historical:return historical
                import material_description_rejection_repair as rejection
                historical=rejection.historical_receipt(db,request)
                if historical:return historical
                import material_description_structural as structural
                historical=structural.historical_receipt(db,request)
                if historical:return historical
                import material_description_json_repair as json_repair
                historical=json_repair.historical_receipt(db,request)
                if historical:return historical
                return store.reconcile(db,row,request,current=current,late_recovery=bool(archived.get('closed')))
            if action=='health':return self.health(db)
            if action=='status':return self.status(db)
            if action=='list_description_repairs':
                import material_description_completion as completion
                return completion.candidates(db,request.get('limit',100),request.get('after',0))
            if action=='list_descriptions':
                return store.listing(db,request.get('limit',1),request.get('exclude',[]),self.model_concurrency)
            if action not in ('dispatch_description','finish_description','release_description_claim'):
                raise ContractError('invalid_description_action')
            row=source(db,request)
            if action=='release_description_claim':return store.release_claim(db,row,request)
            with self.originals.open(row):
                if action=='dispatch_description':
                    return store.dispatch(db,row,request,self.model_concurrency)
                return store.finish(db,row,request)


def main():
    import argparse
    import os
    from pathlib import Path
    import pwd
    import stat
    import psycopg
    from materials_broker import Server,peer_uid
    from materials_protocol import MaterialError
    from material_description_protocol import send,receive,TIMEOUT
    import socketserver
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            self.connection.settimeout(TIMEOUT)
            if peer_uid(self.connection)!=self.server.allowed_uid:
                send(self.wfile,{'status':'error','error_type':'peer_denied'})
                return
            try:
                result=self.server.broker.handle(receive(self.rfile))
            except (MaterialError,ContractError) as exc:
                result={'status':'error','error_type':str(exc)}
            except Exception as exc:
                result={'status':'error','error_type':type(exc).__name__}
            send(self.wfile,result)
    parser=argparse.ArgumentParser()
    parser.add_argument('--socket',default='/run/hermes_ext-descriptions/broker.sock')
    parser.add_argument('--config',type=Path,default=Path('/etc/hermes_ext-material-throughput.json'))
    parser.add_argument('--check',action='store_true')
    args=parser.parse_args()
    from material_acquisition import load_config
    config=load_config(args.config)
    if args.check:
        print(json.dumps({'status':'ready','parser_concurrency':config['parser_concurrency']}));return
    path=Path(args.socket)
    if path.exists():
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise ContractError('unsafe_socket_path')
        path.unlink()
    class DescriptionServer(Server):
        # Set before TCPServer.__init__ invokes listen(), not afterwards.
        request_queue_size=64
    with DescriptionServer(str(path),Handler) as server:
        os.chmod(path,0o660)
        server.allowed_uid=pwd.getpwnam('hermes').pw_uid
        server.broker=Broker(lambda:psycopg.connect('dbname=hermes_ext host=/var/run/postgresql',options='-c statement_timeout=30000'),
                            parser_concurrency=config['parser_concurrency'],model_concurrency=config['model_concurrency'])
        server.serve_forever(poll_interval=0.5)


if __name__=='__main__':
    main()
