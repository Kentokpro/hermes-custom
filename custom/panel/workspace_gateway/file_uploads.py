"""Bounded RPC adapter to the existing HermesExt CAS and PostgreSQL catalogue."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess

from .errors import GatewayError
from .schema import attachment_selection, fields, identifier, integer, text

PYTHON = Path('/opt/hermes_ext/contact-store/.venv/bin/python')
UPLOAD_SCRIPT = Path(__file__).with_name('file_upload_store.py')
CATALOG_SCRIPT = Path(__file__).with_name('hermes_ext_file_catalog.py')
MAX_CHUNK_B64 = 180000


class WorkspaceFileUploads:
    def __init__(self):
        # File support is optional at process bootstrap: a missing parser/runtime
        # must not take down the already accepted text and voice routes.
        self.available = PYTHON.is_file() and UPLOAD_SCRIPT.is_file() and CATALOG_SCRIPT.is_file()

    @staticmethod
    def _run(script, request, *, timeout=90):
        if not PYTHON.is_file() or not script.is_file():
            raise GatewayError('file_service_unavailable', 503)
        try:
            result = subprocess.run(
                [str(PYTHON), '-I', '-B', str(script)],
                input=json.dumps(request, ensure_ascii=False, separators=(',', ':')).encode('utf-8'),
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout, check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            raise GatewayError('file_service_unavailable', 503) from None
        try:
            value = json.loads(result.stdout)
        except (ValueError, UnicodeError):
            raise GatewayError('file_service_invalid_reply', 503) from None
        if not isinstance(value, dict):
            raise GatewayError('file_service_invalid_reply', 503)
        if result.returncode:
            code = value.get('error_type')
            statuses = {
                'attachment_not_found': 404, 'invalid_attachment_selection': 400,
                'media_probe_unavailable': 503, 'unsafe_media_source': 409, 'media_destination_conflict': 409,
                'invalid_action': 400, 'invalid_upload_id': 400, 'invalid_conversation_id': 400,
                'invalid_filename': 400, 'invalid_size': 400, 'invalid_last_modified': 400, 'invalid_mime': 400,
                'invalid_sha256': 400, 'invalid_chunk': 400, 'invalid_chunk_size': 413,
                'upload_not_found': 404, 'upload_id_conflict': 409, 'staging_missing': 409, 'chunk_conflict': 409,
                'upload_offset_conflict': 409, 'upload_not_writable': 409, 'upload_not_finishable': 409,
                'upload_incomplete': 409, 'upload_size_exceeded': 413, 'upload_size_mismatch': 409,
                'upload_sha256_mismatch': 409, 'storage_reserve': 507,
            }
            raise GatewayError(code if code in statuses else 'file_service_unavailable', statuses.get(code,503))
        return value

    def upload(self, actor, draft):
        if not isinstance(draft, dict):
            raise GatewayError('file_upload_invalid', 400)
        action = draft.get('action')
        if action == 'begin':
            fields(draft, {'action','conversation_id','upload_id','filename','mime_type','size_bytes','last_modified_ms'}, {'sha256'})
            body = {
                'action':'begin','conversation_id':identifier(draft['conversation_id']),
                'upload_id':identifier(draft['upload_id']),
                'filename':text(draft['filename'],max_bytes=255),
                'mime_type':text(draft['mime_type'],max_bytes=255),
                'size_bytes':integer(draft['size_bytes'],maximum=2**63-1),
                'last_modified_ms':integer(draft['last_modified_ms'],maximum=2**63-1),
                'account_id':actor.account_id,'actor_id':actor.actor_id,
            }
            if 'sha256' in draft: body['sha256']=text(draft['sha256'],max_bytes=64)
        elif action == 'chunk':
            fields(draft, {'action','conversation_id','upload_id','offset','data'})
            data = text(draft['data'],max_bytes=MAX_CHUNK_B64)
            body = {'action':'chunk','upload_id':identifier(draft['upload_id']),
                    'conversation_id':identifier(draft['conversation_id']),
                    'account_id':actor.account_id,'actor_id':actor.actor_id,
                    'offset':integer(draft['offset'],maximum=2**63-1),'data':data}
        elif action in {'finish','status'}:
            fields(draft, {'action','conversation_id','upload_id'})
            body = {'action':action,'upload_id':identifier(draft['upload_id']),
                    'conversation_id':identifier(draft['conversation_id']),
                    'account_id':actor.account_id,'actor_id':actor.actor_id}
        else:
            raise GatewayError('file_upload_invalid', 400)
        return self._run(UPLOAD_SCRIPT, body, timeout=3600 if action == 'finish' else 90)

    def link_message(self, actor, cid, request_id, ids):
        result = self._run(UPLOAD_SCRIPT, {"action": "link_message", "actor_id": actor.actor_id,
            "conversation_id": identifier(cid), "request_id": identifier(request_id),
            "occurrence_ids": attachment_selection(ids)})
        if result.get("status") != "linked" or result.get("request_id") != request_id or result.get("count") != len(ids):
            raise GatewayError("file_service_invalid_reply", 503)
        return result

    def recover(self):
        if not self.available:
            raise GatewayError('file_service_unavailable', 503)
        return self._run(UPLOAD_SCRIPT, {'action':'recover','limit':1}, timeout=3600)

    def conversation(self, actor, conversation_id, *, occurrence_ids=None):
        if not self.available:
            raise GatewayError('file_service_unavailable', 503)
        request = {"action": "conversation", "conversation_id": identifier(conversation_id), "limit": 100,
                   "actor_id": actor.actor_id, "account_id": actor.account_id}
        if occurrence_ids is not None:
            request["occurrence_ids"] = attachment_selection(occurrence_ids)
        return self._run(CATALOG_SCRIPT, request, timeout=60)
