"""Reviewed unknown-binary exclusion. Never delete or publish fabricated content.

Only Broker.binary_exclude may call this after its own original-file verification
and isolated diagnostic. RPC callers cannot supply a trusted diagnostic.
"""
from __future__ import annotations
import json
from material_description_contract import ContractError, HEX, PIPELINE, MODEL, REASONING
from material_description_outcomes import digest

TABLE = 'hermes_ext_material_binary_exclusions'
POLICY = 'reviewed-unrecognized-binary-v1'
REASON = 'unrecognized_binary_after_diagnostics'
DETAIL = 'Содержимое бинарного файла не распознано после проверки сигнатуры и доступных способов чтения; исключено по согласованному правилу. Оригинал сохранён.'
PINS = {}
DIAGNOSTIC_FIELDS = frozenset({
 'version','source_sha256','size_bytes','header_sha256','detected_format','family',
 'reader_supported','classification','diagnostics_complete','reason',
 'signatures_checked','scope','basis','content_interpreted','executed',
})


def verified_diagnostic(row, diagnostic, *, original_verified=False):
    mid = row.get('message_id')
    expected = PINS.get(mid)
    if (expected is None or row.get('owner') != __HC_ACCOUNT_A__ or row.get('peer') != __HC_PEER_B__
        or row.get('version') != 1 or row.get('kind') != 'document'
        or row.get('method') != 'original:retained' or row.get('mime_type') != 'application/octet-stream'
        or (row.get('source_sha256'),row.get('size_bytes')) != expected):
        raise ContractError('binary_exclusion_source_not_reviewed')
    if original_verified is not True or not isinstance(diagnostic,dict):
        raise ContractError('binary_exclusion_diagnostic_not_verified')
    # Drop nothing silently: unknown fields may carry unreviewed content/scope.
    if set(diagnostic) != DIAGNOSTIC_FIELDS:
        raise ContractError('binary_exclusion_diagnostic_shape')
    if (diagnostic['version'] != 'format-diagnostics-v1'
        or diagnostic['source_sha256'] != expected[0] or diagnostic['size_bytes'] != expected[1]
        or diagnostic['scope'] != 'standalone' or diagnostic['classification'] != 'opaque_binary'
        or diagnostic['diagnostics_complete'] is not True or diagnostic['reader_supported'] is not False
        or diagnostic['content_interpreted'] is not False or diagnostic['executed'] is not False
        or not isinstance(diagnostic['header_sha256'],str)
        or not HEX.fullmatch(diagnostic['header_sha256'])
        or not isinstance(diagnostic['signatures_checked'],list)
        or not diagnostic['signatures_checked']
        or any(not isinstance(v,str) or not v or len(v)>80 for v in diagnostic['signatures_checked'])
        or (diagnostic['detected_format'] is not None and
            (not isinstance(diagnostic['detected_format'],str) or not diagnostic['detected_format']
             or len(diagnostic['detected_format'])>128))
        or any(not isinstance(diagnostic[k],str) or not diagnostic[k] or len(diagnostic[k])>128
               for k in ('family','reason','basis'))):
        raise ContractError('binary_exclusion_diagnostic_not_verified')
    return dict(diagnostic)


def exclude(db,row,diagnostic,*,original_verified=False,apply=False,expected_repair_sha256=None):
    from psycopg.types.json import Jsonb
    import material_description_store as store
    if type(apply) is not bool:raise ContractError('invalid_binary_exclusion_apply')
    if not store.maintenance_open(db):return dict(status='draining',model_calls=0)
    if not store.allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    diagnostic=verified_diagnostic(row,diagnostic,original_verified=original_verified)
    current=db.execute('''SELECT a.source_sha256,a.size_bytes,a.kind,a.mime_type,a.method
        FROM public.hermes_ext_contact_materials a JOIN public.conversation_messages m ON m.id=a.message_id
        JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
        WHERE a.message_id=%s AND a.version=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
          AND c.history_enabled AND c.policy='draft_only' AND a.original_path IS NOT NULL
          AND btrim(a.text_content)='' AND a.parts='[]'::jsonb
          AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)''',
        (row['message_id'],row['version'],row['owner'],row['peer'])).fetchone()
    if current!=(row['source_sha256'],row['size_bytes'],'document','application/octet-stream','original:retained'):
        raise ContractError('binary_exclusion_source_changed')
    key=(row['message_id'],row['version'])
    found=db.execute('SELECT to_jsonb(j) FROM public.hermes_ext_material_description_jobs j WHERE message_id=%s AND source_version=%s FOR UPDATE',key).fetchone()
    if not found:raise ContractError('binary_exclusion_job_missing')
    job=found[0]
    prior=db.execute('SELECT source_sha256,diagnostic_sha256,repair_sha256 FROM public.'+TABLE+' WHERE message_id=%s AND source_version=%s',key).fetchone()
    diag_sha=digest(diagnostic)
    if prior:
        if prior[:2]!=(row['source_sha256'],diag_sha) or job['state']!='excluded' or job['output_version'] is not None:
            raise ContractError('binary_exclusion_saved_conflict')
        if apply and expected_repair_sha256!=prior[2]:raise ContractError('binary_exclusion_preflight_changed')
        return dict(status='already_excluded',message_id=key[0],version=key[1],policy=POLICY,reason=REASON,
                    original_retained=True,content_recognized=False,model_calls=0,repair_sha256=prior[2])
    if (job['state'],job['error_type'],job['stage'],job['next_part'],job['output_version'],
        job['source_sha256'],job['pipeline'],job['model'],job['reasoning']) != (
        'blocked','unsupported_format',0,0,None,row['source_sha256'],PIPELINE,MODEL,REASONING):
        raise ContractError('binary_exclusion_job_changed')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_parts WHERE message_id=%s AND source_version=%s)',key).fetchone()[0]:
        raise ContractError('binary_exclusion_existing_parts')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_description_attempts WHERE message_id=%s AND source_version=%s)',key).fetchone()[0]:
        raise ContractError('binary_exclusion_existing_attempts')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:
        raise ContractError('binary_exclusion_busy_or_unknown')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_acquisition_jobs WHERE message_id=%s AND state='running')",(key[0],)).fetchone()[0]:
        raise ContractError('binary_exclusion_acquisition_active')
    candidate=dict(policy=POLICY,message_id=key[0],source_version=key[1],source_sha256=row['source_sha256'],
                   diagnostic=diagnostic,diagnostic_sha256=diag_sha,original_job=job)
    repair_sha=digest(candidate)
    report=dict(message_id=key[0],version=key[1],policy=POLICY,reason=REASON,reason_detail=DETAIL,
                original_retained=True,content_recognized=False,model_calls=0,repair_sha256=repair_sha)
    if not apply:return dict(report,status='eligible')
    if not isinstance(expected_repair_sha256,str) or not HEX.fullmatch(expected_repair_sha256) or expected_repair_sha256!=repair_sha:
        raise ContractError('binary_exclusion_preflight_changed')
    db.execute('INSERT INTO public.'+TABLE+'''(message_id,source_version,source_sha256,policy,reason,
        reason_detail,diagnostic,diagnostic_sha256,original_job,repair_sha256)
        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
        (*key,row['source_sha256'],POLICY,REASON,DETAIL,Jsonb(diagnostic),diag_sha,Jsonb(job),repair_sha))
    changed=db.execute("""UPDATE public.hermes_ext_material_description_jobs
        SET state='excluded',error_type=%s,retry_after=NULL,updated_at=now()
        WHERE message_id=%s AND source_version=%s AND state='blocked' AND error_type='unsupported_format'
          AND output_version IS NULL""",(REASON,*key))
    if changed.rowcount!=1:raise ContractError('binary_exclusion_job_changed')
    return dict(report,status='excluded')


def note(db,message_id,version,source_sha256):
    row=db.execute('SELECT public.hermes_ext_material_binary_exclusion_note(%s,%s,%s)',
                   (message_id,version,source_sha256)).fetchone()
    return row[0] if row else None


def main():
    import argparse
    from material_description_protocol import call
    parser=argparse.ArgumentParser(description='Review or exclude an explicitly allowed opaque BIN; no model call.')
    for name in ('owner','peer','message-id','version'):parser.add_argument('--'+name,type=int,required=True)
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--expected-repair-sha256')
    args=parser.parse_args()
    request={k:getattr(args,k) for k in ('owner','peer','message_id','version','apply','expected_repair_sha256')}
    result=call(dict(request,action='exclude_binary_description'))
    print(json.dumps(result,ensure_ascii=False))
    return 0 if result.get('status') in ('eligible','excluded','already_excluded') else 2

if __name__=='__main__':raise SystemExit(main())