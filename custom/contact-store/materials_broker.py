"""Scoped original-file access and fenced visual result commits. Run only as nsbridge."""
from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import socket
import socketserver
import stat
import struct
import threading
import signal
import uuid

from materials_protocol import MAX_CHUNK, MaterialError, identity, positive, receive, send

ROOT = Path('/var/lib/hermes_ext/telegram-bridge/material-originals')
DB = 'dbname=hermes_ext host=/var/run/postgresql'
CONFIG = Path('/etc/hermes_ext/materials-broker.json')
BACKFILL_OWNER, BACKFILL_PEER = __HC_ACCOUNT_A__, __HC_ACCOUNT_C__
BACKFILL_IDS = (22589, 22592, 22595, 22598, 22600, 22601, 22602, 22603, 22607, 22678)
MAX_VISUAL_BYTES = 24 * 1024 * 1024


def future_after(config):
    value = datetime.fromisoformat(config['future_after'].replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise MaterialError('invalid_future_cutoff')
    return value.astimezone(timezone.utc)


def source(db, request):
    owner, peer, mid, version = identity(request)
    occurrence_id = request.get('catalog_occurrence_id')
    if occurrence_id is not None:
        try:
            occurrence_id = str(uuid.UUID(str(occurrence_id)))
        except (ValueError,TypeError,AttributeError):
            raise MaterialError('invalid_catalog_occurrence_id') from None
    row = db.execute('SELECT * FROM public.hermes_ext_file_mtproto_source_lookup(%s,%s,%s,%s,%s)',
                     (owner,peer,mid,version,occurrence_id)).fetchone()
    if not row:
        raise MaterialError('missing_stale_or_denied')
    keys = ('message_id','version','source_sha256','original_path','size_bytes','status','parts',
            'error_type','method','source_id','kind','file_name','mime_type','owner','peer',
            'telegram_message_id','sent_at','shared_workspace_access')
    value = dict(zip(keys, row))
    if 'source_sha256' in request and request['source_sha256'] != value['source_sha256']:
        raise MaterialError('source_changed')
    return value


def provenance(row):
    result = {key: row[key] for key in ('owner','peer','message_id','version','source_sha256',
              'size_bytes','kind','file_name','mime_type','telegram_message_id')}
    result.update(source='telegram_mtproto', sent_at=row['sent_at'].isoformat())
    return result


class Originals:
    def __init__(self, root=ROOT):
        self.root = Path(root)
        self.verified = {}
        self.lock = threading.Lock()

    @contextmanager
    def open(self, row):
        digest = row['source_sha256']
        if not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest):
            raise MaterialError('original_unavailable')
        if row['original_path'] != str(self.root / digest):
            raise MaterialError('original_path_mismatch')
        root_info = self.root.lstat()
        if (not stat.S_ISDIR(root_info.st_mode) or root_info.st_uid != os.geteuid()
                or root_info.st_mode & 0o077 or any(p.is_symlink() for p in self.root.parents)):
            raise MaterialError('original_directory_permissions')
        directory = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fd = os.open(digest, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        finally:
            os.close(directory)
        with os.fdopen(fd, 'rb') as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_size != row['size_bytes']:
                raise MaterialError('original_size_mismatch')
            stamp = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
            with self.lock:
                known = self.verified.get(digest)
            if known != stamp:
                if hashlib.file_digest(stream, 'sha256').hexdigest() != digest:
                    raise MaterialError('original_hash_mismatch')
                stream.seek(0)
                with self.lock:
                    if len(self.verified) > 4096:
                        self.verified.clear()
                    self.verified[digest] = stamp
            yield stream
            after = os.fstat(stream.fileno())
            if stamp != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                with self.lock:
                    self.verified.pop(digest, None)
                raise MaterialError('original_changed_during_read')


def eligible(row, cutoff):
    historical = (row['owner']==BACKFILL_OWNER and row['peer']==BACKFILL_PEER
                  and row['message_id'] in BACKFILL_IDS)
    parts = row['parts']
    return ((historical or row['sent_at'] >= cutoff) and row['status']=='needs_ocr'
            and not row['error_type'] and row['method']!='hermes:visual'
            and type(row['size_bytes']) is int and 0 < row['size_bytes'] <= MAX_VISUAL_BYTES
            and len(parts)==1 and parts[0].get('locator')=='image:frame:1'
            and parts[0].get('needs_ocr') is True)


def list_pending(db, cutoff, limit):
    if type(limit) is not int or not 1 <= limit <= 10:
        raise MaterialError('invalid_limit')
    rows = db.execute('''SELECT a.message_id,a.version,m.owner_tg_user_id,m.peer_tg_user_id,a.source_sha256
      FROM public.hermes_ext_contact_materials a JOIN public.conversation_messages m ON m.id=a.message_id
      JOIN public.contacts c USING(owner_tg_user_id,peer_tg_user_id)
      WHERE c.history_enabled AND c.policy='draft_only' AND a.kind=m.media_type
        AND a.status='needs_ocr' AND a.error_type IS NULL AND a.method IS DISTINCT FROM 'hermes:visual'
        AND a.size_bytes BETWEEN 1 AND %s AND a.parts @> '[{"locator":"image:frame:1","needs_ocr":true}]'
        AND jsonb_array_length(a.parts)=1
        AND (m.sent_at >= %s OR (m.owner_tg_user_id=%s AND m.peer_tg_user_id=%s AND a.message_id=ANY(%s)))
        AND NOT EXISTS(SELECT FROM public.hermes_ext_contact_materials n WHERE n.message_id=a.message_id AND n.version>a.version)
        AND NOT EXISTS(SELECT FROM public.hermes_ext_material_claims q WHERE q.message_id=a.message_id AND q.version=a.version)
      ORDER BY a.updated_at,a.message_id LIMIT %s''',
      (MAX_VISUAL_BYTES, cutoff, BACKFILL_OWNER, BACKFILL_PEER, list(BACKFILL_IDS), limit)).fetchall()
    return {'status':'ok','items':[dict(zip(('message_id','version','owner','peer','source_sha256'),row)) for row in rows]}


def claim(db, row, cutoff):
    if not eligible(row, cutoff):
        raise MaterialError('not_eligible_for_visual_processing')
    token = uuid.uuid4()
    result = db.execute('''INSERT INTO public.hermes_ext_material_claims(message_id,version,source_sha256,claim_token,state)
      VALUES(%s,%s,%s,%s,'claimed') ON CONFLICT(message_id,version) DO NOTHING RETURNING claim_token''',
      (row['message_id'],row['version'],row['source_sha256'],token)).fetchone()
    if result is None:
        raise MaterialError('already_claimed_no_automatic_retry')
    return dict(provenance(row), status='claimed', claim_token=str(token))


def dispatch(db, row, request):
    token = uuid.UUID(request['claim_token'])
    updated = db.execute('''UPDATE public.hermes_ext_material_claims SET state='dispatched',dispatched_at=now()
      WHERE message_id=%s AND version=%s AND source_sha256=%s AND claim_token=%s AND state='claimed'
      RETURNING claim_token''',(row['message_id'],row['version'],row['source_sha256'],token)).fetchone()
    if updated is None:
        raise MaterialError('claim_not_dispatchable')
    return {'status':'dispatched','claim_token':str(token)}


def finish(db, row, request):
    from psycopg.types.json import Jsonb
    token = uuid.UUID(request['claim_token'])
    claim_row = db.execute('''SELECT state FROM public.hermes_ext_material_claims
      WHERE message_id=%s AND version=%s AND source_sha256=%s AND claim_token=%s FOR UPDATE''',
      (row['message_id'],row['version'],row['source_sha256'],token)).fetchone()
    if not claim_row or claim_row[0] != 'dispatched':
        raise MaterialError('claim_not_finishable')
    outcome = request.get('outcome')
    if outcome == 'unknown':
        db.execute("UPDATE public.hermes_ext_material_claims SET state='unknown',finished_at=now() WHERE claim_token=%s",(token,))
        db.execute("UPDATE public.hermes_ext_contact_materials SET error_type='visual_outcome_unknown' WHERE message_id=%s AND version=%s",
                   (row['message_id'],row['version']))
        return {'status':'unknown','retry_allowed':False}
    text, model = request.get('text'), request.get('model')
    if (outcome not in ('complete','partial') or not isinstance(text,str) or not text.strip()
            or len(text)>100000 or not isinstance(model,str) or not model.strip() or len(model)>256
            or '\x00' in text+model):
        raise MaterialError('invalid_visual_result')
    complete = outcome=='complete'
    status = 'complete' if complete else 'needs_ocr'
    part = dict(row['parts'][0], text=text, needs_ocr=not complete, model=model,
                from_version=row['version'], visual_method='hermes_vision')
    if complete:
        part.pop('reason',None)
    new_version = row['version']+1
    db.execute('''INSERT INTO public.hermes_ext_contact_materials(message_id,version,source_id,kind,file_name,mime_type,
       status,original_path,source_sha256,size_bytes,method,method_version,text_content,parts,error_type)
       VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'hermes:visual','mtproto-materials-v2',%s,%s,%s)''',
       (row['message_id'],new_version,row['source_id'],row['kind'],row['file_name'],row['mime_type'],status,
        row['original_path'],row['source_sha256'],row['size_bytes'],text,Jsonb([part]),None if complete else 'visual_partial'))
    db.execute('''UPDATE public.hermes_ext_material_claims SET state=%s,finished_at=now(),result_version=%s,model=%s
      WHERE claim_token=%s''',(outcome,new_version,model,token))
    return dict(provenance(row), version=new_version, status=status, text_length=len(text))


class Broker:
    def __init__(self, connect, config, originals=None):
        self.connect = connect
        self.cutoff = future_after(config)
        self.originals = originals or Originals()

    def handle(self, request):
        action = request.get('action') if isinstance(request,dict) else None
        if action=='health':return {'status':'ok','nested_transcripts':1}
        with self.connect() as db:
            if action=='list_pending':
                return list_pending(db,self.cutoff,request.get('limit',1))
            if action not in ('verify','read_chunk','claim','dispatch','finish','read_transcript'):
                raise MaterialError('invalid_action')
            row = source(db,request)
            # A Workspace occurrence carries a read grant to these bytes only.
            if row['shared_workspace_access'] and action not in ('verify','read_chunk'):
                raise MaterialError('missing_stale_or_denied')
            if action in ('claim','dispatch') and not eligible(row,self.cutoff):
                raise MaterialError('not_eligible_for_visual_processing')
            with self.originals.open(row) as original:
                if action=='verify':
                    return dict(provenance(row), status='ok', original_verified=True)
                if action=='read_transcript':
                    from material_nested_stt_access import read_transcript
                    return read_transcript(db,row['owner'],row['peer'],row['message_id'],row['version'],
                                           request.get('child_key'),request.get('offset',0))
                if action=='read_chunk':
                    offset,length=request.get('offset',0),request.get('length',MAX_CHUNK)
                    if (type(offset) is not int or not 0 <= offset <= row['size_bytes']
                            or type(length) is not int or not 1 <= length <= MAX_CHUNK):
                        raise MaterialError('invalid_chunk_range')
                    original.seek(offset)
                    data=original.read(length)
                    return dict(provenance(row),status='ok',offset=offset,data=base64.b64encode(data).decode(),
                                next_offset=offset+len(data) if offset+len(data)<row['size_bytes'] else None)
                if action=='claim':
                    return claim(db,row,self.cutoff)
                if action=='dispatch':
                    return dispatch(db,row,request)
                return finish(db,row,request)


def peer_uid(connection):
    return struct.unpack('3i',connection.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))[1]


class Server(socketserver.ThreadingUnixStreamServer):
    # SIGTERM stops accepting new work, then server_close waits for every
    # already accepted request to finish before systemd replaces the process.
    daemon_threads = False
    block_on_close = True
    request_queue_size = 8


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(60)
        if peer_uid(self.connection) != self.server.allowed_uid:
            send(self.wfile,{'status':'error','error_type':'peer_denied'})
            return
        try:
            result=self.server.broker.handle(receive(self.rfile))
        except MaterialError as exc:
            result={'status':'error','error_type':str(exc)}
        except Exception as exc:
            # No paths, message bodies, SQL parameters or credentials in wire errors/logs.
            result={'status':'error','error_type':type(exc).__name__}
        send(self.wfile,result)


def main():
    import psycopg
    parser=argparse.ArgumentParser()
    parser.add_argument('--socket',default='/run/hermes_ext-materials/broker.sock')
    parser.add_argument('--config',type=Path,default=CONFIG)
    args=parser.parse_args()
    config=json.loads(args.config.read_text())
    broker=Broker(lambda:psycopg.connect(DB,options='-c statement_timeout=30000'),config)
    path=Path(args.socket)
    if path.exists():
        # A stale socket may be removed, but never a regular file or a symlink.
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise MaterialError('unsafe_socket_path')
        path.unlink()
    with Server(str(path),Handler) as server:
        os.chmod(path,0o660)
        server.allowed_uid=pwd.getpwnam('hermes').pw_uid
        server.broker=broker
        def drain(_signum, _frame):
            threading.Thread(target=server.shutdown, name='broker-shutdown', daemon=True).start()
        signal.signal(signal.SIGTERM,drain)
        signal.signal(signal.SIGINT,drain)
        server.serve_forever(poll_interval=0.5)


if __name__=='__main__':
    main()
