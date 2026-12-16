"""Permission- and version-scoped access to canonical embedded speech.

Content from an attached recording is not evidence of the sender's writing
style. All full child speech is retained here, even while its description is
still being summarized or another archive member remains unresolved.
"""
from collections.abc import Mapping

def _tuple(row):
    return tuple(row.values()) if isinstance(row,Mapping) else row

CURRENT = '''EXISTS(SELECT FROM public.hermes_ext_contact_materials latest
 JOIN public.hermes_ext_material_description_jobs j ON j.message_id=n.message_id AND j.source_version=n.source_version
 WHERE latest.message_id=n.message_id AND latest.source_sha256=n.parent_sha256
 AND j.source_sha256=n.parent_sha256
 AND (latest.version=n.source_version OR (latest.version=j.output_version AND j.state='complete'))
 AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials newer
                WHERE newer.message_id=latest.message_id AND newer.version>latest.version))'''


def message_members(db,owner,peer,message_id):
    rows=db.execute('''SELECT n.child_key,n.member_locator,n.member_sha256,n.state,n.transcript,
      n.last_error_type,n.evidence,n.source_version,n.parent_sha256,n.segment_count
      FROM public.hermes_ext_nested_stt_members n
      JOIN public.conversation_messages m ON m.id=n.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
      WHERE n.message_id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
      AND c.history_enabled AND c.policy='draft_only' AND '''+CURRENT+' ORDER BY n.created_at,n.child_key',
      (message_id,owner,peer)).fetchall()
    return [dict(zip(('child_key','locator','source_sha256','state','transcript','reason','evidence',
                     'parent_source_version','parent_source_sha256','segment_count'),_tuple(row)),
                 content_kind='embedded_media_transcript',speaker_identity='unattributed',
                 sender_writing_style_evidence=False) for row in rows]


def inspect(db,owner,peer,through):
    rows=db.execute('''SELECT n.state,count(*),COALESCE(sum(length(n.transcript)),0)
      FROM public.hermes_ext_nested_stt_members n
      JOIN public.conversation_messages m ON m.id=n.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
      WHERE m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND m.tg_message_id<=%s
      AND c.history_enabled AND c.policy='draft_only' AND '''+CURRENT+' GROUP BY n.state',
      (owner,peer,through)).fetchall()
    counts={'nested_stt_members':0,'nested_stt_done':0,'nested_stt_excluded':0,
            'nested_stt_pending':0,'nested_stt_transcript_characters':0}
    for value in rows:
        state,count,chars=_tuple(value)
        counts['nested_stt_members']+=count
        counts['nested_stt_transcript_characters']+=chars
        counts['nested_stt_done' if state=='done' else 'nested_stt_excluded' if state in ('excluded','no_audio') else 'nested_stt_pending']+=count
    return dict(counts=counts,blockers={'nested_stt_pending':counts['nested_stt_pending']} if counts['nested_stt_pending'] else {})


def read_transcript(db,owner,peer,message_id,version,child_key,offset=0):
    import re
    if (any(type(x) is not int or x<=0 for x in (owner,message_id,version)) or type(peer) is not int
            or not isinstance(child_key,str) or not re.fullmatch('[0-9a-f]{64}',child_key)
            or type(offset) is not int or not 0<=offset<=2**31-24001):
        raise ValueError('invalid_nested_transcript_request')
    row=db.execute('''SELECT n.member_locator,n.member_sha256,n.state,n.last_error_type,
      substring(n.transcript FROM %s FOR 24000),length(n.transcript),n.evidence,n.source_version
      FROM public.hermes_ext_nested_stt_members n
      JOIN public.conversation_messages m ON m.id=n.message_id
      JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id AND c.peer_tg_user_id=m.peer_tg_user_id
      WHERE n.child_key=%s AND n.message_id=%s AND m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s
      AND c.history_enabled AND c.policy='draft_only' AND '''+CURRENT+'''
      AND EXISTS(SELECT FROM public.hermes_ext_contact_materials a WHERE a.message_id=n.message_id AND a.version=%s
      AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials newer WHERE newer.message_id=a.message_id AND newer.version>a.version))''',
      (offset+1,child_key,message_id,owner,peer,version)).fetchone()
    if row is None:return {'status':'missing_or_denied'}
    row=_tuple(row)
    result=dict(zip(('locator','source_sha256','state','reason','text','length','evidence','parent_source_version'),row))
    result.update(status='ok',child_key=child_key,content_kind='embedded_media_transcript',
                  speaker_identity='unattributed',sender_writing_style_evidence=False,
                  next_offset=offset+24000 if row[5] and offset+24000<row[5] else None)
    return result
