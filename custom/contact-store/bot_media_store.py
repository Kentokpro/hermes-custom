#!/usr/bin/env python3
"""Bounded JSON protocol for durable, separately namespaced Bot API transcripts.

No network/model/filesystem inputs. Run as hermes; PostgreSQL peer authentication.
The caller must provide metadata from an authenticated, authorized Telegram event.
"""
import json
import re
import sys
import uuid

BOT_KEY = 'hermesagentprivatbot'
ACTORS = frozenset((__HC_ACCOUNT_A__, __HC_ACCOUNT_B__, __HC_ACCOUNT_C__, __HC_ACCOUNT_D__))
DSN = 'dbname=hermes_ext user=hermes host=/var/run/postgresql connect_timeout=5'
MAX_INPUT = 12 * 1024 * 1024
MAX_TRANSCRIPT = 8 * 1024 * 1024
IDENTITY = ('bot_key', 'profile', 'chat_id', 'message_id', 'part_index')
SELECT = ('actor_tg_user_id,source_sha256,source_update_id,status,version,'
          'claim_token,transcript,method,method_version,error_type')
WHERE = 'bot_key=%s AND profile=%s AND chat_id=%s AND message_id=%s AND part_index=%s'


class InvalidRequest(ValueError):
    pass


def integer(value, low=0, high=2**63-1):
    if type(value) is not int or not low <= value <= high:
        raise InvalidRequest('invalid_integer')
    return value


def bounded_text(value, maximum, pattern=None):
    if not isinstance(value, str) or '\x00' in value or len(value) > maximum:
        raise InvalidRequest('invalid_text')
    if pattern and not re.fullmatch(pattern, value):
        raise InvalidRequest('invalid_text')
    return value


def validate(raw):
    if not isinstance(raw, dict):
        raise InvalidRequest('invalid_request')
    r = dict(raw)
    if r.get('action') not in ('get', 'upsert', 'search'):
        raise InvalidRequest('invalid_action')
    r['bot_key'] = r.get('bot_key', BOT_KEY)
    if r['bot_key'] != BOT_KEY:
        raise InvalidRequest('invalid_bot')
    r['profile'] = bounded_text(r.get('profile', 'default'), 64, r'[A-Za-z0-9_.-]+')
    r['chat_id'] = integer(r.get('chat_id'), -(2**63))
    if not r['chat_id']:
        raise InvalidRequest('invalid_chat')
    r['actor_tg_user_id'] = integer(r.get('actor_tg_user_id'), 1)
    if r['actor_tg_user_id'] not in ACTORS:
        raise InvalidRequest('actor_denied')
    if r['action'] == 'search':
        r['query'] = bounded_text(r.get('query'), 256)
        if not r['query'].strip():
            raise InvalidRequest('empty_query')
        r['limit'] = integer(r.get('limit', 10), 1, 20)
        return r
    r['message_id'] = integer(r.get('message_id'), 1)
    r['part_index'] = integer(r.get('part_index', 0), 0, 1000)
    r['source_sha256'] = bounded_text(r.get('source_sha256'), 64, r'[0-9a-f]{64}')
    if r['action'] == 'get':
        return r
    if r.get('status') not in ('processing', 'done', 'failed', 'uncertain'):
        raise InvalidRequest('invalid_status')
    if r['status'] == 'processing':
        r['source_update_id'] = integer(r.get('source_update_id'))
        r['thread_id'] = r.get('thread_id')
        if r['thread_id'] is not None:
            integer(r['thread_id'], 1)
        if r.get('kind') not in ('voice', 'audio', 'video', 'video_note', 'audio_document', 'video_document'):
            raise InvalidRequest('invalid_kind')
        r['caption'] = bounded_text(r.get('caption', ''), 32768)
    else:
        try:
            r['claim_token'] = str(uuid.UUID(r.get('claim_token', '')))
        except (ValueError, AttributeError, TypeError):
            raise InvalidRequest('invalid_claim') from None
        r['method'] = bounded_text(r.get('method', ''), 128, r'[A-Za-z0-9_.:/-]+')
        r['method_version'] = bounded_text(r.get('method_version', ''), 128, r'[A-Za-z0-9_.:/-]+')
        r['error_type'] = None
        r['transcript'] = None
        if r['status'] == 'done':
            r['transcript'] = bounded_text(raw.get('transcript'), MAX_TRANSCRIPT)
            if not r['transcript'].strip() or len(r['transcript'].encode('utf-8')) > MAX_TRANSCRIPT:
                raise InvalidRequest('invalid_transcript')
        else:
            r['error_type'] = bounded_text(raw.get('error_type'), 128, r'[A-Za-z0-9_.-]+')
    return r


def result(row):
    if row[3] == 'done':
        return dict(status='cached', version=row[4], transcript=row[6], method=row[7], method_version=row[8])
    value = dict(status={'processing': 'busy', 'pending': 'missing'}.get(row[3], row[3]), version=row[4])
    if row[3] in ('failed', 'uncertain') and row[9] is not None:
        value['error_type'] = row[9]
    return value


def handle(db, raw):
    """Caller owns transaction; all writes become durable only after commit."""
    r = validate(raw)
    if r['action'] == 'search':
        # Literal substring, no wildcard interpretation; every query explicitly scoped.
        rows = db.execute('''SELECT message_id,part_index,kind,thread_id,
                    substring(transcript from greatest(1,strpos(lower(transcript),lower(%s))-100) for 1200),version
                FROM public.bot_media_transcripts
                WHERE bot_key=%s AND profile=%s AND chat_id=%s AND actor_tg_user_id=%s
                  AND status='done' AND strpos(lower(transcript),lower(%s))>0
                ORDER BY message_id DESC,part_index LIMIT %s''',
                (r['query'],r['bot_key'],r['profile'],r['chat_id'],r['actor_tg_user_id'],r['query'],r['limit'])).fetchall()
        return dict(status='ok', matches=[dict(zip(('message_id','part_index','kind','thread_id','excerpt','version'), x)) for x in rows])
    key = tuple(r[k] for k in IDENTITY)
    if r['action'] == 'get':
        row = db.execute(f'SELECT {SELECT} FROM public.bot_media_transcripts WHERE {WHERE}', key).fetchone()
        if row is None or row[0] != r['actor_tg_user_id']:
            return dict(status='missing')
        return result(row) if row[1] == r['source_sha256'] else dict(status='source_changed')
    if r['status'] != 'processing':
        row = db.execute(f'''UPDATE public.bot_media_transcripts SET status=%s,transcript=%s,
                method=%s,method_version=%s,error_type=%s,updated_at=now()
                WHERE {WHERE} AND actor_tg_user_id=%s AND source_sha256=%s
                AND claim_token=%s::uuid AND status='processing' RETURNING version''',
                (r['status'],r['transcript'],r['method'],r['method_version'],r['error_type']) + key +
                (r['actor_tg_user_id'],r['source_sha256'],r['claim_token'])).fetchone()
        return dict(status='saved', version=row[0], persisted_status=r['status']) if row else dict(status='stale')
    db.execute('''INSERT INTO public.bot_media_transcripts
        (bot_key,profile,chat_id,message_id,part_index,actor_tg_user_id,thread_id,kind,caption,
         source_sha256,source_update_id,status) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending')
        ON CONFLICT DO NOTHING''', key + tuple(r[k] for k in
        ('actor_tg_user_id','thread_id','kind','caption','source_sha256','source_update_id')))
    row = db.execute(f'SELECT {SELECT} FROM public.bot_media_transcripts WHERE {WHERE} FOR UPDATE', key).fetchone()
    if row[0] != r['actor_tg_user_id']:
        return dict(status='denied')
    if r['source_update_id'] < row[2]:
        return dict(status='stale')
    if row[1] == r['source_sha256'] and row[3] in ('done','processing','uncertain'):
        db.execute(f'''UPDATE public.bot_media_transcripts SET source_update_id=%s,
            thread_id=%s,kind=%s,caption=%s,updated_at=now() WHERE {WHERE}''',
            tuple(r[k] for k in ('source_update_id','thread_id','kind','caption')) + key)
        return result(row)
    # Different fingerprints must come from strictly newer updates.
    if row[1] != r['source_sha256'] and r['source_update_id'] <= row[2]:
        return dict(status='stale')
    token = str(uuid.uuid4())
    version = row[4] + (row[3] != 'pending')
    db.execute(f'''UPDATE public.bot_media_transcripts SET source_sha256=%s,source_update_id=%s,
        thread_id=%s,kind=%s,caption=%s,status='processing',claim_token=%s::uuid,version=%s,
        transcript=NULL,method=NULL,method_version=NULL,error_type=NULL,updated_at=now()
        WHERE {WHERE}''', tuple(r[k] for k in ('source_sha256','source_update_id','thread_id','kind','caption')) +
        (token,version) + key)
    return dict(status='claimed', claim_token=token, version=version)


def main():
    try:
        data = sys.stdin.buffer.read(MAX_INPUT + 1)
        if len(data) > MAX_INPUT:
            raise InvalidRequest('input_too_large')
        request = validate(json.loads(data))
        import psycopg
        with psycopg.connect(DSN, options='-c statement_timeout=10000 -c lock_timeout=5000') as db:
            if request['action'] in ('get','search'):
                db.execute('SET TRANSACTION READ ONLY')
            response = handle(db, request)
        # Respond only after successful commit, including successful empty read transactions.
        print(json.dumps(response, ensure_ascii=False, separators=(',', ':')))
        return 0
    except (InvalidRequest, ValueError, UnicodeError, RecursionError) as exc:
        code = str(exc) if isinstance(exc, InvalidRequest) else 'invalid_json'
    except Exception:
        code = 'store_unavailable'
    print(json.dumps(dict(status='error', error_type=code)))
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
