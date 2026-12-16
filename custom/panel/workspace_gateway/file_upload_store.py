"""Resumable Workspace uploads into the existing HermesExt CAS; no Hermes copy."""
from __future__ import annotations

import argparse
import base64
import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import uuid

ROOT = Path('/var/lib/hermes_ext/bot-documents')
DB = 'dbname=hermes_ext host=/var/run/postgresql'
MAX_CHUNK = 131072
RESERVE_BYTES = 1024 ** 3


class UploadError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def uid(value):
    try:
        parsed = uuid.UUID(str(value))
    except (ValueError, TypeError, AttributeError):
        raise UploadError('invalid_upload_id') from None
    if str(parsed) != str(value):
        raise UploadError('invalid_upload_id')
    return parsed


def safe_name(value):
    if not isinstance(value, str) or not value or value in {'.', '..'}:
        raise UploadError('invalid_filename')
    if any(ord(c) < 32 or c in '/\\\x00' for c in value) or len(value.encode('utf-8')) > 255:
        raise UploadError('invalid_filename')
    return value


def private_root():
    try:
        info = ROOT.lstat()
    except OSError:
        raise UploadError('storage_unavailable') from None
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077 or any(p.is_symlink() for p in ROOT.parents)):
        raise UploadError('storage_permissions')


def open_root():
    private_root()
    return os.open(ROOT, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)


def staging_fd(root_fd, name, flags):
    fd = os.open(name, flags | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK, dir_fd=root_fd)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_nlink not in (1, 2):
        os.close(fd)
        raise UploadError('unsafe_staging_file')
    return fd


def hash_fd(fd):
    digest = hashlib.sha256()
    size = 0
    offset = 0
    while True:
        data = os.pread(fd, 1024 * 1024, offset)
        if not data:
            break
        digest.update(data)
        size += len(data)
        offset += len(data)
    return digest.hexdigest(), size


def detected_mime(fd):
    """Classify the open original with the host's read-only magic database."""
    try:
        magic = ctypes.CDLL("libmagic.so.1")
        magic.magic_open.argtypes = [ctypes.c_int]
        magic.magic_open.restype = ctypes.c_void_p
        magic.magic_load.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        magic.magic_descriptor.argtypes = [ctypes.c_void_p, ctypes.c_int]
        magic.magic_descriptor.restype = ctypes.c_char_p
        magic.magic_close.argtypes = [ctypes.c_void_p]
        cookie = magic.magic_open(0x10)  # MAGIC_MIME_TYPE, without expansion or execution
        if not cookie:
            raise OSError("magic_open")
        try:
            if magic.magic_load(cookie, None) != 0:
                raise OSError("magic_load")
            raw = magic.magic_descriptor(cookie, fd)
        finally:
            magic.magic_close(cookie)
        if not raw:
            raise OSError("magic_descriptor")
        result = raw.decode("ascii")
        if not re.fullmatch(r"[a-zA-Z0-9!#$&^_.+-]+/[a-zA-Z0-9!#$&^_.+-]+", result):
            raise ValueError("unrecognized_mime")
        return result
    except (OSError, UnicodeError, ValueError):
        return "application/octet-stream"


def attachment_type(fd):
    mime = detected_mime(fd)
    if mime.startswith(("audio/", "video/")):
        return mime, True
    if mime not in {"application/octet-stream", "application/ogg", "application/mp4", "application/x-matroska"}:
        return mime, False
    # Some valid media containers have an application/* MIME. Probe only the
    # inherited descriptor; neither playlists nor external resources can open.
    formats = {
        "ogg": ("ogg", "ogg"), "matroska": ("x-matroska", "x-matroska"),
        "webm": ("webm", "webm"), "mov": ("mp4", "mp4"), "mp4": ("mp4", "mp4"),
        "wav": ("wav", None), "mp3": ("mpeg", None), "aac": ("aac", None),
        "flac": ("flac", None), "aiff": ("aiff", None), "amr": ("amr", None),
        "ac3": ("ac3", None), "au": ("basic", None), "avi": (None, "x-msvideo"),
        "mpeg": ("mpeg", "mpeg"), "mpegts": (None, "mp2t"), "asf": ("x-ms-wma", "x-ms-asf"),
        "flv": (None, "x-flv"),
    }
    try:
        # ffprobe seeks only within this opened regular file. It receives no pathname.
        os.lseek(fd, 0, os.SEEK_SET)
        result = subprocess.run(
            ["/usr/bin/ffprobe", "-v", "error", "-protocol_whitelist", "fd",
             "-format_whitelist", ",".join(formats), "-probesize", "1048576",
             "-analyzeduration", "3000000", "-show_entries", "format=format_name:stream=codec_type",
             "-of", "json", "-fd", str(fd), "-i", "fd:"],
            pass_fds=(fd,), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, timeout=15, check=False,
        )
        if result.returncode:
            if mime != "application/octet-stream":
                # A known multimedia container still follows temporary retention
                # even if damaged or unsupported by the decoder.
                return mime, True
            return mime, False
        probe = json.loads(result.stdout)
        kinds = {row.get("codec_type") for row in probe.get("streams", [])}
        for name in probe.get("format", {}).get("format_name", "").split(","):
            if name in formats:
                sound, video = formats[name]
                if "video" in kinds and video:
                    return "video/" + video, True
                if "audio" in kinds and sound:
                    return "audio/" + sound, True
        return mime, bool(kinds & {"audio", "video"}) or mime != "application/octet-stream"
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        raise UploadError("media_probe_unavailable") from exc


def media_directory(root_fd, *, create=False):
    if create:
        try:
            os.mkdir(".media-pending", 0o700, dir_fd=root_fd)
            os.fsync(root_fd)
        except FileExistsError:
            pass
    fd = os.open(".media-pending", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
    info = os.fstat(fd)
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        os.close(fd)
        raise UploadError("unsafe_media_directory")
    return fd


def open_upload_bytes(root_fd, stage, upload_id):
    try:
        return staging_fd(root_fd, stage, os.O_RDWR), False
    except FileNotFoundError:
        # A previous finish may have renamed the file just before a PG failure.
        try:
            directory = media_directory(root_fd)
            try:
                fd = staging_fd(directory, str(upload_id), os.O_RDONLY)
                return fd, True
            finally:
                os.close(directory)
        except FileNotFoundError:
            raise UploadError("staging_missing") from None


def retain_temporary_media(root_fd, upload_id, stage, original_stat, already_moved, sha):
    directory = media_directory(root_fd, create=True)
    name = str(upload_id)
    try:
        if original_stat.st_nlink != 1 or stat.S_IMODE(original_stat.st_mode) != 0o600:
            raise UploadError("unsafe_media_source")
        if not already_moved:
            # Linux renameat2 with RENAME_NOREPLACE cannot overwrite an existing
            # object, including one created between inspection and publication.
            rename = ctypes.CDLL(None, use_errno=True).renameat2
            rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            if rename(root_fd, os.fsencode(stage), directory, os.fsencode(name), 1):
                reason = ctypes.get_errno()
                if reason == errno.EEXIST:
                    raise UploadError("media_destination_conflict")
                raise OSError(reason, os.strerror(reason))
        os.fsync(directory)
        os.fsync(root_fd)
        placed = os.stat(name, dir_fd=directory, follow_symlinks=False)
        if (not stat.S_ISREG(placed.st_mode) or placed.st_uid != os.geteuid()
                or placed.st_nlink != 1 or stat.S_IMODE(placed.st_mode) != 0o600
                or (placed.st_dev, placed.st_ino) != (original_stat.st_dev, original_stat.st_ino)):
            raise UploadError("unsafe_media_source")
        return {"adapter": "workspace_media_temp", "upload_id": name, "sha256": sha,
                "device": placed.st_dev, "inode": placed.st_ino}
    finally:
        os.close(directory)


def verify_path(path, expected_sha, expected_size):
    path=Path(path)
    if not path.is_absolute() or any(parent.is_symlink() for parent in (path,*path.parents)):
        raise UploadError('unsafe_original_path')
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK|os.O_CLOEXEC)
    try:
        info=os.fstat(fd)
        actual_sha,actual_size=hash_fd(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or actual_sha!=expected_sha or actual_size!=expected_size:
            raise UploadError('existing_replica_verification_failed')
    finally:
        os.close(fd)


def write_all(fd, data, offset):
    written = 0
    while written < len(data):
        count = os.pwrite(fd, data[written:], offset + written)
        if count <= 0:
            raise UploadError('short_write')
        written += count


class Store:
    def __init__(self, connect=None):
        if connect is None:
            import psycopg
            connect = lambda: psycopg.connect(DB, options='-c statement_timeout=30000')
        self.connect = connect

    @staticmethod
    def _row(db, upload_id, req, *, internal=False):
        row = db.execute('''SELECT upload_id,account_id,actor_id,conversation_id,original_name,
          declared_mime,expected_size,client_last_modified,expected_sha256,received_bytes,staging_name,state,
          occurrence_id,error_code FROM public.hermes_ext_file_upload_jobs WHERE upload_id=%s FOR UPDATE''',
          (upload_id,)).fetchone()
        if row is None:
            raise UploadError('upload_not_found')
        job = dict(zip(('upload_id','account_id','actor_id','conversation_id','original_name',
          'declared_mime','expected_size','client_last_modified','expected_sha256','received_bytes','staging_name','state',
          'occurrence_id','error_code'), row))
        if not internal:
            actor_id, account_id = req.get('actor_id'), req.get('account_id')
            conversation_id = uid(req.get('conversation_id'))
            if (not isinstance(actor_id,str) or type(account_id) is not int
                    or job['actor_id'] != actor_id or str(job['account_id']) != str(account_id)
                    or str(job['conversation_id']) != str(conversation_id)):
                raise UploadError('upload_not_found')
        return job

    def begin(self, req):
        upload_id = uid(req.get('upload_id'))
        conversation_id = uid(req.get('conversation_id'))
        name = safe_name(req.get('filename'))
        mime = req.get('mime_type') or 'application/octet-stream'
        size = req.get('size_bytes')
        last_modified = req.get('last_modified_ms')
        account_id, actor_id = req.get('account_id'), req.get('actor_id')
        if type(size) is not int or size < 0 or size >= 2**63:
            raise UploadError('invalid_size')
        if type(last_modified) is not int or last_modified < 0 or last_modified >= 2**63:
            raise UploadError('invalid_last_modified')
        if type(account_id) is not int or not isinstance(actor_id, str) or not actor_id or len(actor_id) > 256:
            raise UploadError('invalid_actor')
        if not isinstance(mime, str) or not mime or len(mime) > 255 or any(ord(c) < 32 for c in mime):
            raise UploadError('invalid_mime')
        expected = req.get('sha256')
        if expected is not None and (not isinstance(expected, str) or not re.fullmatch('[0-9a-f]{64}', expected)):
            raise UploadError('invalid_sha256')
        stage = '.incoming-' + str(upload_id)
        root_fd = open_root()
        try:
            with self.connect() as db:
                # The row does not exist on the first begin. Serialize its creation
                # with other begins and with finalization before touching the spool.
                db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                           ("workspace-upload:" + str(upload_id),))
                old = db.execute("""SELECT account_id,actor_id,conversation_id,original_name,
                    declared_mime,expected_size,client_last_modified,expected_sha256,
                    received_bytes,state,occurrence_id FROM public.hermes_ext_file_upload_jobs
                    WHERE upload_id=%s FOR UPDATE""", (upload_id,)).fetchone()
                if old is not None:
                    account, actor, cid, filename, declared, length, modified, prior_sha, received, status, oid = old
                    if (str(account), actor, str(cid), filename, declared, length, modified, prior_sha) != (
                        str(account_id), actor_id, str(conversation_id), name, mime, size, last_modified, expected):
                        raise UploadError("upload_id_conflict")
                    if status != "uploading" or received:
                        return {"status": status, "upload_id": str(upload_id), "received_bytes": received,
                                "occurrence_id": str(oid) if oid else None}
                try:
                    fd = os.open(stage, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC,
                                 0o600, dir_fd=root_fd)
                except FileExistsError:
                    fd = staging_fd(root_fd, stage, os.O_RDWR)
                try:
                    # Only a job without a committed chunk can reach this branch.
                    if os.fstat(fd).st_size:
                        os.ftruncate(fd, 0)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.fsync(root_fd)
                if old is None:
                    db.execute("""INSERT INTO public.hermes_ext_file_upload_jobs
                      (upload_id,account_id,actor_id,conversation_id,original_name,declared_mime,
                       expected_size,client_last_modified,expected_sha256,staging_name,state)
                      VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'uploading')""",
                      (upload_id,str(account_id),actor_id,conversation_id,name,mime,size,last_modified,expected,stage))
            return {"status": "uploading", "upload_id": str(upload_id), "received_bytes": 0}
        finally:
            os.close(root_fd)

    def chunk(self, req):
        upload_id = uid(req.get('upload_id'))
        offset = req.get('offset')
        encoded = req.get('data')
        if type(offset) is not int or offset < 0 or not isinstance(encoded, str):
            raise UploadError('invalid_chunk')
        try:
            data = base64.b64decode(encoded, validate=True)
        except (ValueError, TypeError):
            raise UploadError('invalid_chunk') from None
        if not data or len(data) > MAX_CHUNK:
            raise UploadError('invalid_chunk_size')
        digest = hashlib.sha256(data).hexdigest()
        root_fd = open_root()
        try:
            with self.connect() as db:
                job = self._row(db, upload_id, req)
                if job['state'] != 'uploading':
                    if job['state'] == 'registered':
                        return {'status':'registered','upload_id':str(upload_id),
                                'received_bytes':job['received_bytes'],
                                'occurrence_id':str(job['occurrence_id']) if job['occurrence_id'] else None}
                    raise UploadError('upload_not_writable')
                prior = db.execute('''SELECT byte_count,chunk_sha256 FROM public.hermes_ext_file_upload_chunks
                  WHERE upload_id=%s AND byte_offset=%s''',(upload_id,offset)).fetchone()
                if prior:
                    if prior[0] == len(data) and prior[1] == digest:
                        return {'status':'uploading','upload_id':str(upload_id),
                                'received_bytes':job['received_bytes'],'replayed':True}
                    raise UploadError('chunk_conflict')
                if offset != job['received_bytes']:
                    raise UploadError('upload_offset_conflict')
                if job['expected_size'] is not None and offset + len(data) > job['expected_size']:
                    raise UploadError('upload_size_exceeded')
                if shutil.disk_usage(ROOT).free < RESERVE_BYTES + len(data):
                    raise UploadError('storage_reserve')
                fd = staging_fd(root_fd, job['staging_name'], os.O_RDWR)
                try:
                    current_size = os.fstat(fd).st_size
                    if current_size < offset:
                        raise UploadError('staging_truncated')
                    if current_size > offset:
                        os.ftruncate(fd, offset)
                    write_all(fd, data, offset)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                db.execute('''INSERT INTO public.hermes_ext_file_upload_chunks(upload_id,byte_offset,byte_count,chunk_sha256)
                  VALUES(%s,%s,%s,%s)''',(upload_id,offset,len(data),digest))
                total = offset + len(data)
                db.execute('UPDATE public.hermes_ext_file_upload_jobs SET received_bytes=%s,updated_at=now() WHERE upload_id=%s',
                           (total,upload_id))
            return {'status':'uploading','upload_id':str(upload_id),'received_bytes':total}
        finally:
            os.close(root_fd)


    def _find_existing_replica(self, sha, size):
        # CAS is the canonical local store; an existing hash path is reused in place.
        target = ROOT / sha[:2] / sha
        if target.exists() or target.is_symlink():
            root_fd = open_root()
            try:
                prefix_fd = os.open(sha[:2], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
                try:
                    prefix_info=os.fstat(prefix_fd)
                    if not stat.S_ISDIR(prefix_info.st_mode) or prefix_info.st_uid!=os.geteuid() or prefix_info.st_mode & 0o077:
                        raise UploadError('unsafe_cas_directory')
                    fd = os.open(sha, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=prefix_fd)
                    try:
                        info = os.fstat(fd)
                        actual, actual_size = hash_fd(fd)
                        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or actual != sha or actual_size != size:
                            raise UploadError('cas_object_conflict')
                    finally:
                        os.close(fd)
                finally:
                    os.close(prefix_fd)
            finally:
                os.close(root_fd)
            return {'adapter':'workspace_cas','source_ref':None,
                    'locator':{'adapter':'workspace_cas','sha256':sha}}

        # A matching MTProto record is reused only after the existing broker verifies it.
        with self.connect() as db:
            mtproto = db.execute("""SELECT message_id,version,owner_tg_user_id,peer_tg_user_id FROM (
                SELECT DISTINCT ON (a.message_id) a.message_id,a.version,m.owner_tg_user_id,m.peer_tg_user_id
                FROM public.hermes_ext_contact_materials a
                JOIN public.conversation_messages m ON m.id=a.message_id
                JOIN public.contacts c ON c.owner_tg_user_id=m.owner_tg_user_id
                  AND c.peer_tg_user_id=m.peer_tg_user_id
                  AND c.history_enabled IS TRUE AND c.policy='draft_only'
                WHERE lower(a.source_sha256)=%s AND a.size_bytes=%s
                ORDER BY a.message_id,a.version DESC
              ) latest ORDER BY version DESC,message_id DESC LIMIT 10""",(sha,size)).fetchall()
        for message_id, version, owner, peer in mtproto:
            if owner is None or peer is None:
                continue
            try:
                import sys
                sys.path.insert(0,'/opt/hermes_ext/contact-store')
                from materials_protocol import call
                result=call({'action':'verify','owner':int(owner),'peer':int(peer),
                             'message_id':message_id,'version':version})
            except Exception:
                raise UploadError('existing_replica_verification_unavailable') from None
            if (result.get('original_verified') is True and result.get('source_sha256')==sha
                    and result.get('size_bytes')==size):
                return {'adapter':'mtproto_broker','source_ref':str(message_id)+':'+str(version),
                        'locator':{'adapter':'mtproto_broker','owner':int(owner),'peer':int(peer),
                                   'message_id':message_id,'version':version}}

        # Explicit ChatGPT/RDC payloads are also eligible, but only if their bridge verifies bytes.
        with self.connect() as db:
            chatgpt = db.execute("""SELECT id FROM public.chatgpt_imported_materials
              WHERE lower(coalesce(content_sha256,sha256))=%s
                AND coalesce(content_bytes,byte_count)=%s
                AND (payload_id IS NOT NULL OR file_path IS NOT NULL)
              ORDER BY created_at DESC LIMIT 10""",(sha,size)).fetchall()
        for (material_id,) in chatgpt:
            try:
                import sys
                sys.path.insert(0,'/opt/hermes_ext/chatgpt-bridge')
                from materials import Materials
                api=Materials()
                getter=getattr(api,'get',None) or getattr(api,'info',None)
                if getter is None:
                    raise UploadError('existing_replica_verification_unavailable')
                info=getter(str(material_id))
            except Exception:
                raise UploadError('existing_replica_verification_unavailable') from None
            actual_sha=info.get('sha256') or info.get('content_sha256')
            actual_size=info.get('content_bytes') if info.get('content_bytes') is not None else info.get('byte_count')
            verified = actual_sha==sha and actual_size==size and info.get('integrity')=='verified'
            if actual_sha==sha and actual_size==size and info.get('path'):
                verify_path(Path(info['path']),sha,size)
                verified=True
            if verified:
                return {'adapter':'chatgpt_bridge','source_ref':str(material_id),
                        'locator':{'adapter':'chatgpt_bridge','material_id':str(material_id)}}
        return None

    def _mark_failed(self, upload_id, code):
        with self.connect() as db:
            db.execute("""UPDATE public.hermes_ext_file_upload_jobs
              SET state='failed',error_code=%s,updated_at=now()
              WHERE upload_id=%s AND state IN ('uploading','finalizing')""", (code, upload_id))

    def finish(self, req, *, internal=False):
        upload_id = uid(req.get('upload_id'))
        # A lost HTTP acknowledgement, restart reconciliation and another tab
        # can all finish the same upload. Only one may publish and unlink its spool.
        with self.connect() as lock_db:
            locked = lock_db.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                                     ("workspace-upload:" + str(upload_id),)).fetchone()[0]
            if not locked:
                job = self._row(lock_db, upload_id, req, internal=internal)
                return {"status": job["state"], "upload_id": str(upload_id),
                        "received_bytes": job["received_bytes"],
                        "occurrence_id": str(job["occurrence_id"]) if job["occurrence_id"] else None}
            return self._finish_locked(req, upload_id, internal=internal)

    def _finish_locked(self, req, upload_id, *, internal):
        root_fd = open_root()
        try:
            with self.connect() as db:
                job = self._row(db, upload_id, req, internal=internal)
                if job['state'] == 'registered':
                    try:
                        os.unlink(job['staging_name'], dir_fd=root_fd)
                        os.fsync(root_fd)
                    except FileNotFoundError:
                        pass
                    return {'status':'registered','upload_id':str(upload_id),
                            'occurrence_id':str(job['occurrence_id']),'received_bytes':job['received_bytes']}
                if job['state'] not in ('uploading','finalizing'):
                    raise UploadError('upload_not_finishable')
                if job['expected_size'] is not None and job['received_bytes'] != job['expected_size']:
                    raise UploadError('upload_incomplete')
                db.execute("UPDATE public.hermes_ext_file_upload_jobs SET state='finalizing',updated_at=now() WHERE upload_id=%s",
                           (upload_id,))

            # Hash the durable staging file outside the database transaction.
            try:
                fd, already_moved = open_upload_bytes(root_fd, job["staging_name"], upload_id)
                try:
                    info = os.fstat(fd)
                    if info.st_size < job['received_bytes']:
                        raise UploadError('staging_truncated')
                    if info.st_size > job['received_bytes']:
                        if already_moved:
                            raise UploadError("upload_size_mismatch")
                        os.ftruncate(fd, job['received_bytes'])
                    sha, size = hash_fd(fd)
                    mime, is_media = attachment_type(fd)
                    if already_moved and not is_media:
                        raise UploadError("unsafe_media_source")
                finally:
                    os.close(fd)
            except UploadError as exc:
                if exc.code in {'staging_missing','staging_truncated','unsafe_staging_file'}:
                    self._mark_failed(upload_id, exc.code)
                raise
            if size != job['received_bytes'] or (job['expected_size'] is not None and size != job['expected_size']):
                self._mark_failed(upload_id, 'upload_size_mismatch')
                raise UploadError('upload_size_mismatch')
            if job['expected_sha256'] and job['expected_sha256'] != sha:
                with self.connect() as db:
                    db.execute("UPDATE public.hermes_ext_file_upload_jobs SET state='failed',error_code='upload_sha256_mismatch',updated_at=now() WHERE upload_id=%s",
                               (upload_id,))
                raise UploadError('upload_sha256_mismatch')

            try:
                existing = None if is_media else self._find_existing_replica(sha,size)
            except UploadError as exc:
                if exc.code in {'unsafe_cas_directory','cas_object_conflict'}:
                    self._mark_failed(upload_id, exc.code)
                raise
            if is_media:
                adapter = "workspace_media_temp"
                source_ref = str(upload_id)
                locator = retain_temporary_media(root_fd, upload_id, job["staging_name"], info, already_moved, sha)
                register_adapter, register_locator = None, {}
                external_replica = False
            elif existing is None:
                prefix = sha[:2]
                try:
                    os.mkdir(prefix, 0o700, dir_fd=root_fd)
                    os.fsync(root_fd)
                except FileExistsError:
                    pass
                prefix_fd = os.open(prefix, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
                try:
                    prefix_info = os.fstat(prefix_fd)
                    if not stat.S_ISDIR(prefix_info.st_mode) or prefix_info.st_uid != os.geteuid() or prefix_info.st_mode & 0o077:
                        self._mark_failed(upload_id, 'unsafe_cas_directory')
                        raise UploadError('unsafe_cas_directory')
                    try:
                        os.link(job['staging_name'], sha, src_dir_fd=root_fd, dst_dir_fd=prefix_fd, follow_symlinks=False)
                    except FileExistsError:
                        target_fd = os.open(sha, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=prefix_fd)
                        try:
                            target = os.fstat(target_fd)
                            actual_sha, actual_size = hash_fd(target_fd)
                            if (not stat.S_ISREG(target.st_mode) or target.st_uid != os.geteuid()
                                    or actual_size != size or actual_sha != sha):
                                self._mark_failed(upload_id, 'cas_object_conflict')
                                raise UploadError('cas_object_conflict')
                        finally:
                            os.close(target_fd)
                    os.fsync(prefix_fd)
                finally:
                    os.close(prefix_fd)
                adapter='workspace_cas'
                source_ref=str(upload_id)
                locator={'adapter':'workspace_cas','sha256':sha}
                register_adapter=adapter
                register_locator=locator
                external_replica=False
            elif existing['adapter']=='workspace_cas':
                adapter='workspace_cas'
                source_ref=str(upload_id)
                locator=existing['locator']
                register_adapter=adapter
                register_locator=locator
                external_replica=False
            else:
                adapter=existing['adapter']
                source_ref=existing['source_ref']
                locator=existing['locator']
                register_adapter=None
                register_locator={}
                external_replica=True

            # Register the new occurrence against the verified existing original; only
            # create a CAS replica when no verified source already holds these bytes.
            from psycopg.types.json import Jsonb
            with self.connect() as db:
                occurrence = db.execute("""SELECT public.hermes_ext_file_register_occurrence(
                  'workspace',%s::text,'workspace_actor',%s::text,%s::text,%s::text,NULL::text,NULL::text,%s::text,%s::text,%s::bigint,%s::text,%s::text,
                  jsonb_build_object('upload_id',%s::text,'conversation_id',%s::text,'declared_mime',%s::text,'storage_reused',%s::boolean,
                                     'retention',%s::text),
                  %s::text,%s::jsonb,now())""",
                  (str(upload_id),job['actor_id'],str(job['account_id']),str(job['conversation_id']),
                   job['original_name'],mime,size,sha,'stt_pending' if is_media else 'uploaded',str(upload_id),str(job['conversation_id']),
                   job['declared_mime'],existing is not None,'temporary_until_transcribed' if is_media else 'retained',
                   register_adapter,Jsonb(register_locator))).fetchone()[0]
                if is_media:
                    db.execute("""INSERT INTO public.hermes_ext_file_replicas
                        (object_key,adapter,source_ref,locator,state,verified_at)
                        VALUES(%s,'workspace_media_temp',%s,%s,'verified',now())
                        ON CONFLICT(adapter,source_ref) DO NOTHING""", ("sha256:" + sha, source_ref, Jsonb(locator)))
                    matching = db.execute("""SELECT 1 FROM public.hermes_ext_file_replicas
                        WHERE adapter='workspace_media_temp' AND source_ref=%s AND object_key=%s
                        AND locator=%s AND state='verified'""", (source_ref, "sha256:" + sha, Jsonb(locator))).fetchone()
                    if not matching:
                        raise UploadError("media_destination_conflict")
                elif external_replica:
                    db.execute("""INSERT INTO public.hermes_ext_file_replicas
                      (object_key,adapter,source_ref,locator,state,verified_at)
                      VALUES(%s,%s,%s,%s,'verified',now())
                      ON CONFLICT(adapter,source_ref) DO UPDATE SET object_key=EXCLUDED.object_key,
                        locator=EXCLUDED.locator,state='verified',verified_at=now(),updated_at=now()""",
                      ('sha256:'+sha,adapter,source_ref,Jsonb(locator)))
                db.execute("""UPDATE public.hermes_ext_file_objects SET state='verified',updated_at=now()
                  WHERE object_key=%s""",('sha256:'+sha,))
                if adapter == 'workspace_cas':
                    db.execute("""UPDATE public.hermes_ext_file_replicas SET state='verified',verified_at=now(),updated_at=now()
                      WHERE adapter='workspace_cas' AND source_ref=%s AND object_key=%s""",(str(upload_id),'sha256:'+sha))
                db.execute("""INSERT INTO public.hermes_ext_file_links
                  (occurrence_id,target_kind,target_id,relation,created_by_kind,created_by_id)
                  VALUES(%s,'conversation',%s,'attachment','workspace_actor',%s)
                  ON CONFLICT(occurrence_id,target_kind,target_id,relation) DO NOTHING""",
                  (occurrence,str(job['conversation_id']),job['actor_id']))
                db.execute("""UPDATE public.hermes_ext_file_upload_jobs SET state='registered',occurrence_id=%s,
                  error_code=NULL,updated_at=now() WHERE upload_id=%s""",(occurrence,upload_id))
                if is_media:
                    db.execute("SELECT public.hermes_ext_workspace_stt_register_upload(%s::uuid)", (upload_id,))

            try:
                os.unlink(job['staging_name'], dir_fd=root_fd)
                os.fsync(root_fd)
            except FileNotFoundError:
                pass
            return {'status':'registered','upload_id':str(upload_id),'occurrence_id':str(occurrence),
                    'object_key':'sha256:'+sha,'sha256':sha,'size_bytes':size,
                    'filename':job['original_name'],'mime_type':mime}
        finally:
            os.close(root_fd)

    def recover(self, req=None):
        """Resume only durable finalizing uploads; leave incomplete uploads resumable."""
        limit = 100 if req is None else req.get('limit', 100)
        if type(limit) is not int or not 1 <= limit <= 500:
            raise UploadError('invalid_recovery_limit')
        with self.connect() as db:
            rows = db.execute("""SELECT upload_id FROM public.hermes_ext_file_upload_jobs
              WHERE state='finalizing' ORDER BY updated_at,upload_id LIMIT %s""", (limit,)).fetchall()
            remaining = db.execute("""SELECT count(*) FROM public.hermes_ext_file_upload_jobs
              WHERE state='finalizing'""").fetchone()[0]
        recovered = 0
        failed = 0
        for (upload_id,) in rows:
            try:
                result = self.finish({'upload_id': str(upload_id)}, internal=True)
                if result.get('status') == 'registered':
                    recovered += 1
            except UploadError as exc:
                failed += 1
                if exc.code in {'staging_missing','staging_truncated','upload_size_mismatch',
                                'upload_sha256_mismatch','unsafe_staging_file','unsafe_cas_directory',
                                'cas_object_conflict', 'unsafe_media_source', 'unsafe_media_directory',
                                'media_destination_conflict'}:
                    with self.connect() as db:
                        db.execute("""UPDATE public.hermes_ext_file_upload_jobs
                          SET state='failed',error_code=%s,updated_at=now()
                          WHERE upload_id=%s AND state='finalizing'""", (exc.code, upload_id))
        with self.connect() as db:
            remaining = db.execute("""SELECT count(*) FROM public.hermes_ext_file_upload_jobs
              WHERE state='finalizing'""").fetchone()[0]
        return {'status':'ok','recovered':recovered,'failed':failed,'remaining_finalizing':remaining,
                'scanned':len(rows)}

    def link_message(self, req):
        cid = uid(req.get("conversation_id"))
        message_id = uid(req.get("request_id"))
        actor = req.get("actor_id")
        selected = req.get("occurrence_ids")
        if not isinstance(actor, str) or not actor or not isinstance(selected, list) or not 1 <= len(selected) <= 100:
            raise UploadError("invalid_attachment_selection")
        ids = [uid(value) for value in selected]
        if len(set(ids)) != len(ids):
            raise UploadError("invalid_attachment_selection")
        with self.connect() as db:
            rows = db.execute("""SELECT occurrence_id FROM public.hermes_ext_file_occurrences
                WHERE source_kind='workspace' AND conversation_ref=%s AND occurrence_id=ANY(%s::uuid[])""",
                              (str(cid), ids)).fetchall()
            if {row[0] for row in rows} != set(ids):
                raise UploadError("attachment_not_found")
            db.execute("""INSERT INTO public.hermes_ext_file_links
                (occurrence_id,target_kind,target_id,relation,created_by_kind,created_by_id)
                SELECT oid,'message',%s,'attachment','workspace_actor',%s FROM unnest(%s::uuid[]) AS oid
                ON CONFLICT(occurrence_id,target_kind,target_id,relation) DO NOTHING""",
                       (str(message_id), actor, ids))
            count = db.execute("""SELECT count(*) FROM public.hermes_ext_file_links
                WHERE target_kind='message' AND target_id=%s AND relation='attachment'
                  AND created_by_kind='workspace_actor' AND created_by_id=%s AND occurrence_id=ANY(%s::uuid[])""",
                               (str(message_id), actor, ids)).fetchone()[0]
            if count != len(ids):
                raise UploadError("message_link_conflict")
        return {"status": "linked", "request_id": str(message_id), "count": count}

    def status(self, req):
        upload_id = uid(req.get('upload_id'))
        with self.connect() as db:
            job = self._row(db, upload_id, req)
            active = False
            if job["state"] == "finalizing":
                active = not db.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0))",
                                        ("workspace-upload:" + str(upload_id),)).fetchone()[0]
        return {'status':job['state'],'finalizer_active':active,'upload_id':str(upload_id),'received_bytes':job['received_bytes'],
                'expected_size':job['expected_size'],'occurrence_id':str(job['occurrence_id']) if job['occurrence_id'] else None,
                'error_code':job['error_code']}

    def handle(self, request):
        action = request.get('action') if isinstance(request, dict) else None
        if action == 'begin': return self.begin(request)
        if action == 'chunk': return self.chunk(request)
        if action == 'finish': return self.finish(request)
        if action == 'status': return self.status(request)
        if action == 'recover': return self.recover(request)
        if action == "link_message":
            return self.link_message(request)
        raise UploadError('invalid_action')


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--json',action='store_true')
    args=parser.parse_args()
    try:
        request=json.load(sys.stdin)
        result=Store().handle(request)
        print(json.dumps(result,ensure_ascii=False,separators=(',',':')))
    except UploadError as exc:
        print(json.dumps({'status':'error','error_type':exc.code},separators=(',',':')))
        raise SystemExit(2)
    except Exception as exc:
        print(json.dumps({'status':'error','error_type':type(exc).__name__},separators=(',',':')))
        raise SystemExit(3)

if __name__ == '__main__':
    main()
