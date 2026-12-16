"""One exact, reviewed correction of three non-speech archive transcripts.

No provider, queue replay, source rebuild, description rewrite or new publication.
The before-state pin is mandatory. All changes share a transaction and the
existing STT/maintenance fences. Unknown or manually changed states fail closed.
"""
import hashlib
import json
from psycopg.types.json import Jsonb
from material_description_contract import ContractError, canonical
from stt_text_quality import classify

POLICY='nested-recognized-words-correction-v1'
OWNER=__HC_ACCOUNT_A__
PEER=__HC_PEER_B__
MESSAGE_ID=0
SOURCE_VERSION=1
OUTPUT_VERSION=2
SOURCE_SHA256=''
PUBLICATION_TEXT_SHA256=''
EXPECTED_MEMBERS=6
TARGETS=()
MAINTENANCE_LOCK=730303015
STT_LOCK=730303014

def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()

def text_sha(text):
    return hashlib.sha256(text.encode()).hexdigest()

def fail(reason):
    raise ContractError('stt_quality_'+reason)

def _validate_request(request):
    if (request.get('message_id')!=MESSAGE_ID or request.get('owner')!=OWNER or request.get('peer')!=PEER
        or request.get('version')!=SOURCE_VERSION or request.get('source_sha256')!=SOURCE_SHA256):
        fail('repair_scope_denied')
    if type(request.get('execute',False)) is not bool:
        fail('invalid_execute')

def _source(db,*,lock=False):
    found=db.execute("""SELECT m.tg_message_id,m.media_type,m.body,m.direction,m.sent_at,
      a.version,a.source_sha256,a.source_id,a.kind,a.file_name,a.mime_type,a.size_bytes,
      c.history_enabled,c.policy,to_jsonb(a),to_jsonb(j),to_jsonb(p)
      FROM public.conversation_messages m JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
      JOIN public.hermes_ext_contact_materials a ON a.message_id=m.id AND a.version=%s
      JOIN public.hermes_ext_material_description_jobs j ON j.message_id=m.id AND j.source_version=a.version
      JOIN public.hermes_ext_contact_materials p ON p.message_id=m.id AND p.version=j.output_version
      WHERE m.id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
      AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials newer
        WHERE newer.message_id=m.id AND newer.version>p.version)"""+
      (" FOR SHARE OF m FOR UPDATE OF a,j,p" if lock else ""),
      (SOURCE_VERSION,MESSAGE_ID,OWNER,PEER)).fetchone()
    if not found or not found[12] or found[13]!='draft_only' or found[1]!='document':
        fail('source_changed_or_denied')
    source,job,published=found[14:]
    if (source['source_sha256']!=SOURCE_SHA256 or published['source_sha256']!=SOURCE_SHA256
        or source['kind']!='document' or published['kind']!='document'
        or job['state']!='complete' or job['source_sha256']!=SOURCE_SHA256
        or published['version']!=OUTPUT_VERSION or published['status']!='complete'
        or published['method']!='ai:attachment-description'
        or published['method_version']!='attachment-description-v2'
        or text_sha(published['text_content'])!=PUBLICATION_TEXT_SHA256):
        fail('publication_changed')
    parts=published.get('parts')
    if not isinstance(parts,list) or len(parts)!=1 or parts[0].get('locator')!='description:root':
        fail('publication_metadata_changed')
    values=list(found[:12]);values[4]=values[4].isoformat()
    fingerprint={'fingerprint':digest(values)}
    row=dict(source,owner=OWNER,peer=PEER)
    return row,job,published,fingerprint

def _snapshot(db,*,lock=False):
    row,job,published,fingerprint=_source(db,lock=lock)
    children=[v[0] for v in db.execute("""SELECT to_jsonb(n) FROM public.hermes_ext_nested_stt_members n
      WHERE message_id=%s AND source_version=%s ORDER BY child_key"""+
      (' FOR UPDATE OF n' if lock else ''),(MESSAGE_ID,SOURCE_VERSION))]
    if len(children)!=EXPECTED_MEMBERS or any(
        c['parent_sha256']!=SOURCE_SHA256 or c['source_snapshot']!=fingerprint
        or c['owner_tg_user_id']!=OWNER or c['peer_tg_user_id']!=PEER
        or c['state'] not in ('done','excluded','no_audio') for c in children):
        fail('child_inventory_changed')
    segments=[v[0] for v in db.execute("""SELECT to_jsonb(s) FROM public.stt_segments s
      WHERE message_id=%s ORDER BY source_sha256,pipeline_version,model,segment_index"""+
      (' FOR UPDATE OF s' if lock else ''),(MESSAGE_ID,))]
    # Completed description history is an immutable witness, never repaired here.
    history=db.execute("""SELECT encode(sha256(convert_to(COALESCE(jsonb_agg(to_jsonb(d)
      ORDER BY stage,part_index)::text,'[]'),'UTF8')),'hex')
      FROM public.hermes_ext_material_description_parts d
      WHERE message_id=%s AND source_version=%s""",(MESSAGE_ID,SOURCE_VERSION)).fetchone()[0]
    states=[]
    for target in TARGETS:
        child=next((c for c in children if c['child_key']==target['child_key']),None)
        if not child or child['member_sha256']!=target['member_sha256'] or child['size_bytes']!=target['size_bytes']:
            fail('target_identity_changed')
        if child['segment_count']!=1 or child['attempts']!=1:
            fail('target_attempt_changed')
        matching=[s for s in segments if s['source_sha256']==child['member_sha256']]
        if len(matching)!=1:
            fail('target_segment_changed')
        segment=matching[0]
        if (segment['pipeline_version']!=child['pipeline_version'] or segment['model']!=child['model']
            or segment['segment_index']!=0):
            fail('target_segment_changed')
        if child['state']=='done':
            proof=classify(child['transcript'])
            if (proof['reason']!=target['reason'] or proof['raw_sha256']!=target['raw_sha256']
                or proof['raw_characters']!=target['raw_characters'] or segment['state']!='done'
                or segment['transcript']!=child['transcript']):
                fail('target_response_changed')
            states.append('ready')
        elif child['state']=='excluded':
            correction=(child.get('evidence') or {}).get('quality_repair') or {}
            validation=(segment.get('media_evidence') or {}).get('speech_validation') or {}
            if (child['transcript'] is not None or child['last_error_type']!=target['reason']
                or correction.get('policy')!=POLICY or correction.get('raw_sha256')!=target['raw_sha256']
                or correction.get('publication_text_sha256')!=PUBLICATION_TEXT_SHA256
                or segment['state']!='failed' or segment['transcript'] is not None
                or segment['error_type']!=target['reason']
                or validation.get('raw_sha256')!=target['raw_sha256']):
                fail('target_correction_changed')
            states.append('already_applied')
        else:
            fail('target_state_changed')
    if len(set(states))!=1:
        fail('partial_prior_correction')
    snapshot=dict(source=row,job=job,publication=published,children=children,segments=segments,
                  description_history_sha256=history)
    return snapshot,states[0]

def _public(snapshot,status):
    return dict(status=status,policy=POLICY,message_id=MESSAGE_ID,source_version=SOURCE_VERSION,
        output_version=OUTPUT_VERSION,source_sha256=SOURCE_SHA256,
        plan_sha256=digest(snapshot),targets=[dict(child_key=t['child_key'],reason=t['reason'],
          raw_sha256=t['raw_sha256'],raw_characters=t['raw_characters']) for t in TARGETS],
        target_count=len(TARGETS),model_calls=0,description_text_unchanged=True,
        publication_text_sha256=PUBLICATION_TEXT_SHA256,
        description_history_sha256=snapshot['description_history_sha256'],
        remaining_speech_members=sum(c['state']=='done' and c['child_key'] not in {t['child_key'] for t in TARGETS}
                                     for c in snapshot['children']))

def _immutable_publication(publication):
    result=dict(publication)
    parts=[]
    for part in result.pop('parts'):
        part=dict(part)
        for key in ('nested_media','nested_exclusions','processing_status','semantic_source_complete'):
            part.pop(key,None)
        coverage=dict(part.get('coverage_tree',{}))
        for key in ('excluded_nested_media','excluded_nested_segments','semantic_source_complete'):
            coverage.pop(key,None)
        part['coverage_tree']=coverage;parts.append(part)
    return dict(result,parts=parts)

def repair(db,request,*,originals=None):
    _validate_request(request)
    execute=request.get('execute',False)
    if execute and originals is None:fail('original_guard_required')
    with db.transaction():
        if execute:
            for name,key in (('maintenance_busy',MAINTENANCE_LOCK),('worker_busy',STT_LOCK)):
                if not db.execute('SELECT pg_try_advisory_xact_lock(%s)',(key,)).fetchone()[0]:
                    fail(name)
            db.execute("""SELECT revision FROM public.dialog_source_versions
              WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s FOR UPDATE""",(OWNER,PEER)).fetchone()
        before,status=_snapshot(db,lock=execute)
        plan=_public(before,status)
        if not execute:
            return plan
        expected=request.get('plan_sha256')
        prior_pins={c.get('evidence',{}).get('quality_repair',{}).get('plan_sha256')
                    for c in before['children'] if c['child_key'] in {t['child_key'] for t in TARGETS}}
        if not isinstance(expected,str) or expected!=plan['plan_sha256'] and not (
            status=='already_applied' and prior_pins=={expected}):
            fail('repair_pin_changed')
        if status=='already_applied':
            return dict(plan,applied=False,already_applied=True)
        guard=originals.open(before['source'])
        with guard:
            targets={t['child_key']:t for t in TARGETS}
            for child in before['children']:
                target=targets.get(child['child_key'])
                if not target:continue
                proof=classify(child['transcript'])
                correction=dict(policy=POLICY,plan_sha256=plan['plan_sha256'],
                  raw_sha256=proof['raw_sha256'],raw_characters=proof['raw_characters'],
                  publication_text_sha256=PUBLICATION_TEXT_SHA256,model_calls=0)
                evidence=dict(child['evidence'],quality_repair=correction,
                  validation_policy='recognized-words-v1',source_silence_confirmed=False,
                  empty_segment_indexes=[0],excluded_segments=[dict(segment_index=0,reason=target['reason'],validation=proof)],
                  full_transcript_preserved=False)
                db.execute("""UPDATE public.hermes_ext_nested_stt_members SET state='excluded',
                  transcript=NULL,last_error_type=%s,evidence=%s,retry_after=NULL,updated_at=now()
                  WHERE child_key=%s""",(target['reason'],Jsonb(evidence),child['child_key']))
                db.execute("""UPDATE public.stt_segments SET state='failed',transcript=NULL,error_type=%s,
                  media_evidence=COALESCE(media_evidence,'{}'::jsonb)||%s,updated_at=now()
                  WHERE message_id=%s AND source_sha256=%s AND pipeline_version=%s AND model=%s AND segment_index=0""",
                  (target['reason'],Jsonb(dict(speech_validation=proof,quality_repair=correction)),
                   MESSAGE_ID,child['member_sha256'],child['pipeline_version'],child['model']))
            import material_element_exclusion
            parts=[material_element_exclusion.annotate_publication(db,dict(before['source'],version=OUTPUT_VERSION),p)
                   for p in before['publication']['parts']]
            db.execute("""UPDATE public.hermes_ext_contact_materials SET parts=%s
              WHERE message_id=%s AND version=%s""",(Jsonb(parts),MESSAGE_ID,OUTPUT_VERSION))
            after,after_status=_snapshot(db,lock=True)
            target_keys={t['child_key'] for t in TARGETS}
            target_hashes={t['member_sha256'] for t in TARGETS}
            stable=(after_status=='already_applied' and after['source']==before['source']
                and after['job']==before['job']
                and after['description_history_sha256']==before['description_history_sha256']
                and _immutable_publication(after['publication'])==_immutable_publication(before['publication'])
                and [c for c in after['children'] if c['child_key'] not in target_keys]==
                    [c for c in before['children'] if c['child_key'] not in target_keys]
                and [s for s in after['segments'] if s['source_sha256'] not in target_hashes]==
                    [s for s in before['segments'] if s['source_sha256'] not in target_hashes])
            if not stable:fail('repair_postcheck_failed')
            result=_public(after,'applied')
            result.update(applied=True,already_applied=False,reviewed_plan_sha256=plan['plan_sha256'],
                          changed_children=len(TARGETS),publication_metadata_updated=True)
            return result

def broker_request(broker,request):
    with broker.connect() as db:
        return repair(db,request,originals=broker.originals)
