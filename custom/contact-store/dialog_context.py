"""HermesExt full-fidelity conversation context. No original messages are deleted."""
import json
from collections.abc import Mapping
from stt_empty_policy import NOTE_SQL as STT_EXCLUSION_SQL
from material_description_contract import MODEL,REASONING,PIPELINE
from material_description_overview import accepted_sql as accepted_overview_sql, completion_metadata as overview_metadata
from material_description_readiness import (EXCLUSION_SQL,BINARY_EXCLUSION_SQL,
    ENCRYPTED_EXCLUSION_SQL,NESTED_STT_EXCLUSION_SQL,RETAINED_EXCLUSION_SQL,
    PHOTO_WAIVER_SQL,HISTORICAL_WAIVER_SQL)
LIMIT=200_000
MATERIAL_CONTEXT_CHARS=12_000

def row_values(row, columns):
 """Support both psycopg dict_row (drafts-cli) and tuple_row (memory worker)."""
 if isinstance(row,Mapping):
  return tuple(row[column] for column in columns)
 if len(row)!=len(columns):
  raise ValueError("context_row_shape_mismatch")
 return tuple(row)

def message_lines(db,owner,peer,through):
 rows=db.execute(f"""SELECT m.tg_message_id,m.sent_at,m.direction,m.body,m.media_type,t.transcript,
 CASE WHEN a.version IS NOT NULL AND NOT {HISTORICAL_WAIVER_SQL} THEN jsonb_build_object('message_id',m.id,'version',a.version,'kind',a.kind,
 'name',a.file_name,'sha256',a.source_sha256,'status',CASE WHEN {RETAINED_EXCLUSION_SQL} THEN 'excluded' ELSE a.status END,'text',left(a.text_content,%s),
 'characters',length(a.text_content),'excerpt_only',length(a.text_content)>%s,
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
 LEFT JOIN LATERAL (SELECT a.* FROM public.hermes_ext_contact_materials a
  WHERE a.message_id=m.id AND a.kind=m.media_type ORDER BY a.version DESC LIMIT 1) a ON true
 WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
   AND EXISTS(SELECT FROM public.contacts scope_contact
      WHERE scope_contact.owner_tg_user_id=m.owner_tg_user_id
        AND scope_contact.peer_tg_user_id=m.peer_tg_user_id
        AND scope_contact.history_enabled AND scope_contact.policy='draft_only')
   AND m.tg_message_id<=%s
 ORDER BY m.tg_message_id,m.id""",(MATERIAL_CONTEXT_CHARS,MATERIAL_CONTEXT_CHARS,
                                 PIPELINE,PIPELINE,MODEL,REASONING,owner,peer,through))
 columns=("tg_message_id","sent_at","direction","body","media_type","transcript","material","no_audio_outcome","stt_exclusion","historical_material_waived","historical_stt_waived")
 for row in rows:
  mid,when,direction,body,media,transcript,material,no_audio_outcome,stt_exclusion,historical_material_waived,historical_stt_waived=row_values(row,columns)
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
   yield mid,json.dumps(payload,ensure_ascii=False,separators=(",",":"))
def split_tail(rows, limit=LIMIT):
 """Keep the smallest whole-message suffix containing at least limit chars.

 The crossing message is retained in full. A single oversized latest message
 is never compressed or truncated. An empty prefix needs no summary.
 """
 if limit <= 0:
  raise ValueError("fresh_context_limit_must_be_positive")
 size=0;start=len(rows)
 while start and size<limit:
  start-=1;size+=len(rows[start][1])+1
 return rows[:start],rows[start:]

def context(db,owner,peer,through,*,allow_partial=False):
 from nscontact.config import load_config
 cfg=load_config()
 if cfg.get("enabled"):
  from nscontact.context import build_legacy_context
  return build_legacy_context(db,owner,peer,through,allow_partial=allow_partial)
 rows=list(message_lines(db,owner,peer,through))
 total=sum(len(line)+1 for _,line in rows)
 prefix,tail=split_tail(rows)
 tail_chars=sum(len(line)+1 for _,line in tail)
 base={"source_count":len(rows),"source_char_count":total,
       "fresh_char_count":tail_chars,"fresh_target_chars":LIMIT}
 # Completeness of material descriptions does not gate explicitly permitted
 # partial-context drafts. It remains visible to the renderer and diagnostics.
 pending_materials=0
 pending_nested_media=0
 for _,line in rows:
  item=json.loads(line)
  if item.get('material'):
   pending_nested_media+=sum(member.get('state') not in ('done','excluded','no_audio') for member in item['material'].get('nested_media',[]))
   pending_materials+=not (item['material'].get('description_complete',False) or item['material'].get('exclusion_reason') in ('encrypted','unrecognized_binary_after_diagnostics','web_page_without_embedded_photo'))
  elif item.get('media_untranscribed') in ('photo','document'):
   pending_materials+=1
 base.update(material_context_complete=not (pending_materials or pending_nested_media),pending_material_count=pending_materials,
             pending_nested_media_count=pending_nested_media)
 if not prefix:
  return dict(base,status="complete",summary=None,summary_char_count=0,
              messages=[json.loads(line) for _,line in rows])
 desired=prefix[-1][0]
 base["target_summary_through"]=desired
 def needs_summary(reason, **details):
  if not allow_partial:
   return dict(base,status="needs_compaction",reason=reason,**details)
  # Only the explicit draft policy may request this. A stale/mismatched
  # summary is omitted, never presented as current. The whole fresh suffix
  # and its trigger stay unchanged; memory callers retain their strict path.
  return dict(base,status="partial",reason=reason,context_complete=False,
              summary=None,summary_char_count=0,**details,
              omitted_message_count=len(prefix),
              omitted_char_count=sum(len(line)+1 for _,line in prefix),
              omitted_through_message_id=prefix[-1][0],
              retained_from_message_id=tail[0][0],
              retained_through_message_id=tail[-1][0],
              messages=[json.loads(line) for _,line in tail])
 saved=db.execute("""SELECT through_message_id,summary_text,source_char_count
 FROM dialog_context_summaries WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s AND NOT invalidated""",(owner,peer)).fetchone()
 if not saved:
  return needs_summary("missing_or_invalidated_summary")
 boundary,summary,prior_chars=row_values(saved,("through_message_id","summary_text","source_char_count"))
 if not isinstance(boundary,int) or isinstance(boundary,bool) or boundary!=desired or not isinstance(summary,str) or not summary.strip():
  return needs_summary("summary_boundary_mismatch",previous_summary_through=boundary)
 # Summary is additional context, never deducted from the original fresh tail.
 return dict(base,status="compacted",summary_char_count=len(summary),
             summary={"through_message_id":boundary,"text":summary},
             messages=[json.loads(line) for _,line in tail])


