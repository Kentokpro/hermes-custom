"""Prepared PostgreSQL sources; acceptance/exclusion semantics preserved from installed reader.

The query is intentionally independent of legacy rolling-summary assembly.
It reads full accepted text and PostgreSQL tuple versions without source mutations.
"""
from .core import PreparedMessage, ordered, canonical_json
import json
from collections.abc import Mapping
from stt_empty_policy import NOTE_SQL as STT_EXCLUSION_SQL
from material_description_contract import MODEL,REASONING,PIPELINE
from material_description_overview import accepted_sql as accepted_overview_sql, completion_metadata as overview_metadata
from material_description_readiness import (EXCLUSION_SQL,BINARY_EXCLUSION_SQL,
    ENCRYPTED_EXCLUSION_SQL,NESTED_STT_EXCLUSION_SQL,RETAINED_EXCLUSION_SQL,
    PHOTO_WAIVER_SQL,HISTORICAL_WAIVER_SQL)

def row_values(row, columns):
 """Support both psycopg dict_row (drafts-cli) and tuple_row (memory worker)."""
 if isinstance(row,Mapping):
  return tuple(row[column] for column in columns)
 if len(row)!=len(columns):
  raise ValueError("context_row_shape_mismatch")
 return tuple(row)

def load_messages(db,owner,peer,through,*,source_ids=None):
 if any(type(x) is not int for x in (owner,peer,through)) or owner<=0 or peer==0 or through<0:
  raise ValueError("invalid_source_scope")
 if source_ids is not None and (not isinstance(source_ids,(list,tuple)) or
     any(type(x) is not int or x<=0 for x in source_ids)):
  raise ValueError("invalid_source_ids")
 prepared=[]
 rows=db.execute(f"""SELECT m.id,m.xmin::text AS xmin,t.xmin::text AS transcript_xmin,a._snapshot_version AS material_xmin,m.tg_message_id,m.sent_at,m.direction,m.body,m.media_type,t.transcript,
 CASE WHEN a.version IS NOT NULL AND NOT {HISTORICAL_WAIVER_SQL} THEN jsonb_build_object('message_id',m.id,'version',a.version,'kind',a.kind,
 'name',a.file_name,'sha256',a.source_sha256,'status',CASE WHEN {RETAINED_EXCLUSION_SQL} THEN 'excluded' ELSE a.status END,'text',a.text_content,
 'characters',length(a.text_content),'excerpt_only',false,
 'exclusion_reason',CASE WHEN {BINARY_EXCLUSION_SQL} THEN 'unrecognized_binary_after_diagnostics'
   WHEN {NESTED_STT_EXCLUSION_SQL} THEN 'nested_media_without_recognized_speech'
   WHEN {ENCRYPTED_EXCLUSION_SQL} THEN 'encrypted' END,
 'exclusion',public.hermes_ext_material_binary_exclusion_note(m.id,a.version,a.source_sha256),
 '_element_exclusion',public.hermes_ext_material_element_exclusion_note(m.id,a.version,a.source_sha256),
 '_nested_whole_excluded',{NESTED_STT_EXCLUSION_SQL},
 '_overview_accepted',{accepted_overview_sql('a')},
 '_compaction_photo_waiver',{PHOTO_WAIVER_SQL},
 'nested_media',public.hermes_ext_nested_stt_content(m.id,a.version,a.source_sha256,true),
 'content_kind',CASE WHEN {RETAINED_EXCLUSION_SQL} THEN 'policy_exclusion' WHEN a.method='ai:attachment-description' THEN 'description'
                     WHEN btrim(a.text_content)<>'' THEN 'legacy_extraction' ELSE 'pending' END,
 'description_complete',a.status='complete' AND a.method='ai:attachment-description'
   AND a.method_version=%s AND btrim(a.text_content)<>'' AND EXISTS(
    SELECT FROM public.hermes_ext_material_description_jobs d
    WHERE d.message_id=m.id AND d.output_version=a.version AND d.source_sha256=a.source_sha256
      AND d.state='complete' AND d.pipeline=%s AND d.model=%s AND d.reasoning=%s)) END AS material,
 CASE WHEN m.media_type IN ('voice','audio','video','video_note')
   AND NULLIF(btrim(t.transcript),'') IS NULL
   THEN public.hermes_ext_stt_no_audio_outcome(m.id) END AS no_audio_outcome,
 CASE WHEN m.media_type IN ('voice','audio','video','video_note') THEN {STT_EXCLUSION_SQL} END AS stt_exclusion,
 {HISTORICAL_WAIVER_SQL} AS historical_material_waived,
 CASE WHEN FALSE /* legacy recipient-specific exemption disabled */ AND m.media_type='video'
      THEN public.hermes_ext_compaction_historical_waived(m.id,'stt') ELSE false END AS historical_stt_waived
 FROM conversation_messages m LEFT JOIN message_transcripts t ON t.message_id=m.id
 LEFT JOIN LATERAL (SELECT a.*,a.xmin::text AS _snapshot_version FROM public.hermes_ext_contact_materials a
  WHERE a.message_id=m.id AND a.kind=m.media_type ORDER BY a.version DESC LIMIT 1) a ON true
 WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
   AND EXISTS(SELECT FROM public.contacts scope_contact
      WHERE scope_contact.owner_tg_user_id=m.owner_tg_user_id
        AND scope_contact.peer_tg_user_id=m.peer_tg_user_id
        AND scope_contact.history_enabled AND scope_contact.policy='draft_only')
   AND m.tg_message_id<=%s
   AND (%s::bigint[] IS NULL OR m.id=ANY(%s::bigint[]))
 ORDER BY m.sent_at,m.tg_message_id,m.id""",(PIPELINE,PIPELINE,MODEL,REASONING,owner,peer,through,source_ids,source_ids))
 columns=("id","xmin","transcript_xmin","material_xmin","tg_message_id","sent_at","direction","body","media_type","transcript","material","no_audio_outcome","stt_exclusion","historical_material_waived","historical_stt_waived")
 for row in rows:
  source_id,message_version,transcript_version,material_version,mid,when,direction,body,media,transcript,material,no_audio_outcome,stt_exclusion,historical_material_waived,historical_stt_waived=row_values(row,columns)
  if not isinstance(mid,int) or isinstance(mid,bool):
   raise ValueError("context_message_id_not_integer")
  if direction not in ("incoming","outgoing","unknown"):
   raise ValueError("context_direction_invalid")
  if any(value is not None and not isinstance(value,str) for value in (body,transcript)):
   raise ValueError("context_text_not_string")
  payload={"id":mid,"date":when.isoformat() if hasattr(when,"isoformat") else str(when),"direction":direction}
  if body:payload["text"]=body
  if stt_exclusion:payload["stt_exclusion"]=stt_exclusion
  if transcript:payload["transcript"]=transcript
  elif no_audio_outcome:payload["media_no_audio"]=no_audio_outcome
  if material is not None:
   # Only the SQL-verified acceptance ledger may enable this metadata. Apply it
   # before existing speech/exclusion guards, which retain their precedence.
   if material.pop('_overview_accepted',False) is True:
    material.update(overview_metadata())
   if material.pop('_compaction_photo_waiver',False) is True:
    material.update(status='excluded',content_kind='policy_exclusion',processing_status='excluded',
      exclusion_reason='web_page_without_embedded_photo',semantic_source_complete=False,
      description_complete=False,exclusion={'reason':'web_page_without_embedded_photo',
      'source_available':False,'original_retained':False},text='',length=0)
   import material_element_exclusion
   material=material_element_exclusion.access_metadata(material,legacy=material.get('exclusion'),
     elements=material.pop('_element_exclusion',None),nested=material.get('nested_media'),
     whole_nested=material.pop('_nested_whole_excluded',False))
   payload["material"]=material
  elif media in ("sticker","custom_emoji"):payload["media_not_archived"]=media
  elif media and not transcript and not no_audio_outcome and not stt_exclusion and not historical_material_waived and not historical_stt_waived:payload["media_untranscribed"]=media
  if any(k in payload for k in ("text","transcript","material","media_untranscribed","media_not_archived","media_no_audio","stt_exclusion")):
   version=canonical_json({"message":message_version,"transcript":transcript_version,"material":material_version})
   prepared.append(PreparedMessage.from_payload(source_id,payload,version))
 return ordered(prepared)
