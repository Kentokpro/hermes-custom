#!/usr/bin/env python3
"""Authenticated local owner entry to the normal Hermes environment."""
from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import pwd
import signal
import socket
import struct
import tempfile
import threading
import time
import uuid

from jobs_store import Jobs
from payload_store import PayloadStore, MAX_CHUNK_BYTES, MAX_FILE_BYTES
from materials import Materials

DATA_DIR = Path('/opt/hermes-home/.local/share/hermes_ext-chatgpt-bridge')
SOCKET_PATH = Path('/run/hermes_ext-chatgpt/bridge.sock')
CLIENT_USER = 'assistant-bridge'
ACTOR = 'chatgpt_rdc_owner_1'
OWNER_ID = __HC_ACCOUNT_A__
MAX_FRAME = 512_000
PAGE_BYTES = 65_536
INLINE_RESULT_BYTES = 65_536
INLINE_DECISION_BYTES = 16_384
DECISION_PAGE_ITEMS = 20
VERSION = '2026-11-06-r2'


def uid(value):
    if not isinstance(value, str):
        raise ValueError('UUID required')
    return str(uuid.UUID(value))


def public_payload(meta):
    return {k: v for k, v in meta.items() if k != 'path'}


class Bridge:
    def __init__(self, root=DATA_DIR, *, materials=None):
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.root, 0o700)
        self.jobs = Jobs(self.root / 'jobs.sqlite3')
        self.payloads = PayloadStore(self.root / 'payloads')
        self.materials = materials or Materials(payloads=self.payloads)
        self.stop = threading.Event()
        self.verification_lock = threading.Lock()
        self.verifications = {}
        self._decision_payload_ids = {}

    def inline_payload(self, rid, text, kind='text', name='request.txt'):
        if not isinstance(text, str):
            raise ValueError('text must be a string')
        data = text.encode('utf-8', 'strict')
        tid = str(uuid.uuid5(uuid.UUID(rid), 'input-' + kind))
        meta = self.payloads.init(tid, kind, name, len(data), hashlib.sha256(data).hexdigest())
        for offset in range(0, len(data), MAX_CHUNK_BYTES):
            self.payloads.put(meta['id'], offset, data[offset:offset + MAX_CHUNK_BYTES])
        return self.payloads.finish(meta['id'])

    def verified_payload(self, pid, kind=None):
        meta = self.payloads.get(uid(pid))
        if not meta or meta['status'] != 'complete':
            raise ValueError('payload is not completely received and verified')
        if kind and meta['kind'] != kind:
            raise ValueError('payload kind mismatch')
        return meta

    def start_verification(self, pid):
        pid = uid(pid)
        with self.verification_lock:
            state = self.verifications.get(pid)
            if state and state['status'] in ('verifying', 'failed'):
                return dict(state)
            meta = self.payloads.get(pid)
            if not meta:
                raise ValueError('unknown payload')
            if meta['status'] == 'complete':
                return public_payload(meta)
            if meta['received'] != meta['total_bytes']:
                raise ValueError('payload incomplete')
            self.verifications[pid] = {'id': pid, 'status': 'verifying',
                                       'received': meta['received'], 'total_bytes': meta['total_bytes']}
            def verify():
                try:
                    outcome = public_payload(self.payloads.finish(pid))
                except Exception as exc:
                    outcome = {'id': pid, 'status': 'failed', 'error_type': type(exc).__name__,
                               'error': str(exc)}
                with self.verification_lock:
                    self.verifications[pid] = outcome
            threading.Thread(target=verify, daemon=True, name='payload-verification').start()
            return dict(self.verifications[pid])

    def transfer_status(self, pid):
        pid = uid(pid)
        with self.verification_lock:
            state = self.verifications.get(pid)
            if state:
                return dict(state)
        meta = self.payloads.get(pid)
        if not meta:
            raise ValueError('unknown payload')
        return public_payload(meta)

    def status(self, jid):
        row = self.jobs.get(jid)
        if not row:
            return {'ok': False, 'error_type': 'not_found'}
        fields = ('id', 'status', 'stage', 'created', 'started', 'updated', 'finished',
                  'progress_at', 'conversation_id', 'session_id', 'error_type',
                  'error_detail', 'cancel_requested')
        out = {k: row.get(k) for k in fields}
        out['result'] = None
        out['result_complete'] = False
        if row.get('result_payload_id'):
            meta = self.verified_payload(row['result_payload_id'])
            out.update(result_payload_id=meta['id'], result_bytes=meta['size'],
                       result_sha256=meta['sha256'])
            if meta['size'] <= INLINE_RESULT_BYTES:
                out['result'] = Path(meta['path']).read_text(encoding='utf-8', errors='strict')
                out['result_complete'] = True
            else:
                out['result_operation'] = 'result'
                out['result_next_offset'] = 0
        elif row.get('result') is not None:
            raw = row['result'].encode('utf-8')
            out.update(result_bytes=len(raw), result_sha256=hashlib.sha256(raw).hexdigest())
            if len(raw) <= INLINE_RESULT_BYTES:
                out['result'] = row['result']
                out['result_complete'] = True
            else:
                out['result_operation'] = 'result'
                out['result_next_offset'] = 0
        decisions = self.decisions(row['id'])
        out['approvals'] = decisions['decisions']
        out['approvals_count'] = decisions['total_count']
        out['approvals_next_offset'] = decisions['next_offset']
        out['approvals_operation'] = 'decisions'
        return {'ok': True, 'job': out}

    def _decision_payload(self, row):
        cache = getattr(self, '_decision_payload_ids', None)
        if cache is None:
            self._decision_payload_ids = cache = {}
        if row['id'] in cache:
            return self.verified_payload(cache[row['id']])
        # The reviewed action is immutable. Mutable answer/status timestamps
        # must not change this blob or its idempotency key after approval.
        review = {k: row[k] for k in ('id', 'job_id', 'kind', 'description', 'digest', 'created')}
        review['details'] = json.loads(row['details'])
        raw = json.dumps(review, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
        rid = str(uuid.uuid5(uuid.UUID(row['id']), 'approval-details'))
        meta = self.payloads.init(rid, 'result', 'approval-details.json', len(raw), hashlib.sha256(raw).hexdigest())
        if meta['status'] != 'complete':
            for offset in range(0, len(raw), MAX_CHUNK_BYTES):
                self.payloads.put(meta['id'], offset, raw[offset:offset + MAX_CHUNK_BYTES])
            meta = self.payloads.finish(meta['id'])
        cache[row['id']] = meta['id']
        return meta

    def _public_decision(self, row):
        encoded = json.dumps(row, ensure_ascii=False).encode('utf-8')
        if len(encoded) <= INLINE_DECISION_BYTES:
            return {**row, 'details_complete': True}
        meta = self._decision_payload(row)
        out = {k: row.get(k) for k in ('id', 'job_id', 'kind', 'digest', 'status', 'created', 'updated')}
        out.update(details=None, details_complete=False, details_payload=public_payload(meta),
                   details_operation='decision', details_next_offset=0,
                   read_command='hermes_ext-client decision ' + row['id'])
        return out

    def decisions(self, jid, offset=0, limit=DECISION_PAGE_ITEMS):
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= DECISION_PAGE_ITEMS:
            raise ValueError('invalid decisions page; limit must be 1..20')
        if self.jobs.get(jid) is None:
            raise ValueError('job not found')
        # One snapshot for this response. The pending set can change between
        # requests; status always exposes its current total and first page.
        with self.jobs.transaction():
            total = self.jobs.pending_count(jid)
            if offset > total:
                raise ValueError('offset beyond pending decisions; refresh status')
            rows = self.jobs.pending(jid, limit=limit, offset=offset)
        next_offset = offset + len(rows)
        return {'decisions': [self._public_decision(row) for row in rows],
                'offset': offset, 'next_offset': next_offset if next_offset < total else None,
                'total_count': total, 'eof': next_offset == total}

    def decision(self, aid, offset=0, limit=PAGE_BYTES):
        row = self.jobs.decision(aid)
        if row is None:
            raise ValueError('decision not found')
        meta = self._decision_payload(row)
        return {'approval_id': row['id'], 'status': row['status'], 'digest': row['digest'],
                'page': self.payloads.read(meta['id'], offset, limit)}

    def result(self, jid, offset=0, limit=PAGE_BYTES):
        row = self.jobs.get(jid)
        if not row:
            raise ValueError('job not found')
        if row.get('result_payload_id'):
            return self.payloads.read(row['result_payload_id'], offset, limit)
        if row.get('result') is None:
            raise ValueError('result not available')
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= MAX_CHUNK_BYTES:
            raise ValueError('invalid result page')
        raw = row['result'].encode('utf-8')
        if offset > len(raw):
            raise ValueError('offset beyond result')
        part = raw[offset:offset + limit]
        return {'data_b64': base64.b64encode(part).decode(), 'offset': offset,
                'next_offset': offset + len(part), 'eof': offset + len(part) == len(raw),
                'total_bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest(),
                'chunk_sha256': hashlib.sha256(part).hexdigest()}

    def contact_context_payload(self, peer):
        # Reuse the installed canonical renderer; no separate recent-80/1400-char cuts.
        if type(peer) is not int or peer <= 0:
            raise ValueError('invalid peer')
        import sys
        import psycopg
        if '/opt/hermes_ext/contact-store' not in sys.path:
            sys.path.insert(0, '/opt/hermes_ext/contact-store')
        import dialog_context
        with psycopg.connect('dbname=hermes_ext user=hermes host=/var/run/postgresql',
                             options='-c default_transaction_read_only=on') as db:
            enabled = db.execute("SELECT 1 FROM contacts WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s "
                                 "AND history_enabled AND policy<>'disabled'", (OWNER_ID, peer)).fetchone()
            if not enabled:
                raise ValueError('contact not enabled for reading')
            maximum = db.execute('SELECT max(tg_message_id) FROM conversation_messages '
                                 'WHERE owner_tg_user_id=%s AND peer_tg_user_id=%s', (OWNER_ID, peer)).fetchone()[0]
            if maximum is None:
                raise ValueError('contact history has not been imported')
            result = dialog_context.context(db, OWNER_ID, peer, maximum)
            result.update(owner_tg_user_id=OWNER_ID, peer_tg_user_id=peer, through_message_id=maximum)
        return self.inline_payload(str(uuid.uuid4()), json.dumps(result, ensure_ascii=False),
                                   name='contact-context.json')

    def handle(self, req):
        if not isinstance(req, dict) or req.get('protocol') != 1:
            raise ValueError('protocol mismatch')
        op = req.get('op')
        if op == 'health':
            return {'ok': True, 'status': 'ready', 'version': VERSION, 'backend': 'hermes_ext',
                    'source': 'chatgpt_rdc', 'actor': ACTOR, 'runtime': 'configured_hermes',
                    'limits': {'text_total_bytes': None, 'result_total_bytes': None,
                               'file_bytes': MAX_FILE_BYTES, 'chunk_bytes': MAX_CHUNK_BYTES,
                               'frame_bytes': MAX_FRAME, 'result_page_bytes': PAGE_BYTES,
                               'bridge_job_time_limit_seconds': None},
                    'operations': ['ask', 'status', 'result', 'cancel', 'approve', 'answer', 'decision', 'decisions', 'save_text',
                                   'search', 'material_info', 'material_read', 'transfer_init',
                                   'transfer_put', 'transfer_finish', 'transfer_status', 'transfer_read']}
        if op in ('transfer_init', 'upload_init'):
            kind = req.get('kind', 'file')
            if kind not in ('text', 'file'):
                raise ValueError('client may upload only text or file payloads')
            meta = self.payloads.init(uid(req.get('request_id')), kind,
                                      req.get('name', req.get('filename')), req.get('size'), req.get('sha256'))
            return {'ok': True, 'payload': public_payload(meta), 'upload': public_payload(meta)}
        if op in ('transfer_put', 'upload_chunk'):
            data = req.get('data_b64')
            if not isinstance(data, str) or len(data) > (MAX_CHUNK_BYTES + 2) // 3 * 4:
                raise ValueError('invalid chunk')
            meta = self.payloads.put(uid(req.get('payload_id', req.get('upload_id'))), req.get('offset'),
                                      base64.b64decode(data, validate=True))
            return {'ok': True, 'payload': public_payload(meta), 'received': meta['received']}
        if op == 'transfer_finish':
            return {'ok': True, 'payload': self.start_verification(req.get('payload_id'))}
        if op == 'transfer_status':
            return {'ok': True, 'payload': self.transfer_status(req.get('payload_id'))}
        if op == 'transfer_read':
            return {'ok': True, 'page': self.payloads.read(uid(req.get('payload_id')), req.get('offset', 0), req.get('limit', PAGE_BYTES))}
        if op == 'upload_finish':
            pid = uid(req.get('upload_id'))
            meta = self.payloads.finish(pid)
            return {'ok': True, **self.materials.save(meta['request_id'], meta['name'], pid)}
        if op == 'ask':
            rid = uid(req.get('request_id'))
            meta = self.verified_payload(req['payload_id'], 'text') if 'payload_id' in req else self.inline_payload(rid, req.get('text'))
            if meta['size'] == 0:
                raise ValueError('empty question')
            material_ids = req.get('material_ids', [])
            if not isinstance(material_ids, list):
                raise ValueError('material_ids must be an array')
            material_ids = [uid(m) for m in material_ids]
            # Validate references now, load full source paths only when executing.
            for mid in material_ids:
                self.materials.get(mid)
            options = {'conversation': req.get('conversation', 'main'), 'material_ids': material_ids}
            if req.get('peer_id') is not None:
                if type(req['peer_id']) is not int or req['peer_id'] <= 0:
                    raise ValueError('invalid peer_id')
                options['peer_id'] = req['peer_id']
            row = self.jobs.create(rid, meta['id'], options, ACTOR)
            return {'ok': True, 'job_id': row['id'], 'status': row['status'],
                    'conversation_id': row['conversation_id'], 'input_bytes': meta['size'],
                    'input_sha256': meta['sha256']}
        if op == 'status':
            return self.status(uid(req.get('job_id')))
        if op == 'result':
            return {'ok': True, 'page': self.result(uid(req.get('job_id')), req.get('offset', 0), req.get('limit', PAGE_BYTES))}
        if op == 'decisions':
            return {'ok': True, **self.decisions(uid(req.get('job_id')), req.get('offset', 0), req.get('limit', DECISION_PAGE_ITEMS))}
        if op == 'decision':
            return {'ok': True, **self.decision(uid(req.get('approval_id')), req.get('offset', 0), req.get('limit', PAGE_BYTES))}
        if op == 'cancel':
            row = self.jobs.cancel(uid(req.get('job_id')))
            return {'ok': True, 'job_id': row['id'], 'status': row['status'],
                    'cancel_requested': bool(row['cancel_requested']),
                    'notice': 'Completed external actions are not reversed by cancellation.'}
        if op == 'approve':
            decision = self.jobs.answer_decision(uid(req.get('approval_id')), req.get('decision'), req.get('digest'))
            return {'ok': True, 'approval_id': decision['id'], 'status': decision['status']}
        if op == 'answer':
            decision = self.jobs.answer_clarification(uid(req.get('approval_id')), req.get('answers'), req.get('digest'))
            return {'ok': True, 'approval_id': decision['id'], 'status': decision['status']}
        if op in ('save_text', 'material_register'):
            rid = uid(req.get('request_id'))
            meta = self.verified_payload(req['payload_id']) if 'payload_id' in req else self.inline_payload(rid, req.get('text'))
            return {'ok': True, **self.materials.save(rid, req.get('title'), meta['id'])}
        if op == 'material_info':
            meta = self.materials.get(uid(req.get('material_id')))
            return {'ok': True, 'material': {k: v for k, v in meta.items() if k not in ('path', 'file_path')}}
        if op == 'material_read':
            page = self.materials.read(uid(req.get('material_id')), req.get('offset', 0), req.get('limit', PAGE_BYTES))
            page.pop('text', None)  # transport bytes once; CLI decodes UTF-8 at page boundaries
            return {'ok': True, 'page': page}
        if op == 'search':
            return {'ok': True, **self.materials.search(req.get('query'), req.get('cursor'), req.get('limit', 20))}
        if op == 'contact_history':
            # Full canonical context is a paginated payload; additional archive
            # search remains available via normal HermesExt tools in Hermes.
            meta = self.contact_context_payload(req.get('peer_id'))
            return {'ok': True, 'payload': public_payload(meta),
                    'notice': 'Canonical context snapshot; use normal Hermes archive tools for full-history search.'}
        raise ValueError('operation not allowed')

    def work(self):
        from runtime_adapter import run_job
        while not self.stop.wait(0.25):
            job = self.jobs.claim()
            if not job:
                continue
            try:
                run_job(job, self, self.stop)
            except Exception as exc:
                self.jobs.finish(job['id'], error_type=type(exc).__name__,
                                 error_detail=str(exc), status='failed')


def peer_uid(sock):
    return struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[1]


def serve_client(sock, bridge, expected_uid):
    sock.settimeout(15)
    try:
        if peer_uid(sock) != expected_uid:
            out = {'ok': False, 'error_type': 'unauthorized'}
        else:
            data = bytearray()
            while b'\n' not in data:
                part = sock.recv(min(65536, MAX_FRAME + 1 - len(data)))
                if not part:
                    raise ValueError('incomplete request')
                data.extend(part)
                if len(data) > MAX_FRAME:
                    raise ValueError('request frame too large; use transfer chunks')
            line, rest = data.split(b'\n', 1)
            if rest:
                raise ValueError('one request per connection required')
            out = bridge.handle(json.loads(line.decode('utf-8', 'strict')))
    except Exception as exc:
        out = {'ok': False, 'error_type': type(exc).__name__, 'error': str(exc)}
    try:
        sock.sendall((json.dumps(out, ensure_ascii=False, default=str) + '\n').encode())
    except (BrokenPipeError, ConnectionResetError, TimeoutError):
        # The request has a durable idempotency key. A dropped response is not
        # permission to repeat an agent action; status/retry uses that same key.
        pass
    finally:
        sock.close()


def main():
    if os.geteuid() != pwd.getpwnam('hermes').pw_uid:
        raise SystemExit('run as hermes')
    os.umask(0o077)
    client = pwd.getpwnam(CLIENT_USER)
    bridge = Bridge()
    bridge.jobs.interrupted_on_start()
    worker = threading.Thread(target=bridge.work, daemon=False, name='hermes-owner-worker')
    worker.start()
    def stop(_sig, _frame):
        bridge.stop.set()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    SOCKET_PATH.parent.mkdir(parents=True, exist_ok=True)
    os.chown(SOCKET_PATH.parent, -1, client.pw_gid)
    os.chmod(SOCKET_PATH.parent, 0o710)
    if SOCKET_PATH.exists():
        SOCKET_PATH.unlink()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(SOCKET_PATH))
        os.chown(SOCKET_PATH, -1, client.pw_gid)
        os.chmod(SOCKET_PATH, 0o660)
        listener.listen(16)
        listener.settimeout(1)
        while not bridge.stop.is_set():
            try:
                conn, _ = listener.accept()
            except socket.timeout:
                continue
            threading.Thread(target=serve_client, args=(conn, bridge, client.pw_uid), daemon=True).start()
    worker.join(timeout=20)
    if worker.is_alive():
        raise SystemExit('worker termination pending; systemd KillMode=control-group will reap descendants')


if __name__ == '__main__':
    main()
