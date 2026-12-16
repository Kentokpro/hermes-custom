"""Workspace attachment STT. Originals remain owned by the catalog and its job ledger."""
from __future__ import annotations

import base64
import hashlib
import http.client
import importlib
import json
import math
import os
import re
import selectors
import socket
import stat
import struct
import subprocess
import sys
import time
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path


MODEL = "openai/whisper-large-v3-turbo"
SEGMENT_MS = 600_000
AUDIO_LIMIT = 24 * 1024 * 1024
RESPONSE_LIMIT = 2 * 1024 * 1024
WORKER_CONFIG = Path("/etc/hermes_ext-workspace-gateway/worker.json")
CONTACT_STORE = Path("/opt/hermes_ext/contact-store")
RELEASES = Path("/opt/hermes_ext/desk-workspace/releases")
_DIGEST = re.compile(r"[a-f0-9]{64}")


class TransportError(Exception):
    """Stable local error code, safe for the job ledger."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class Track:
    index: int
    start_ms: int
    rate: int
    samples: int
    digital_silence: bool

    @property
    def length_ms(self):
        return (self.samples * 1000 + self.rate - 1) // self.rate


@dataclass(frozen=True)
class MediaInfo:
    source_sha256: str
    identity: tuple[int, ...]
    duration_ms: int
    tracks: tuple[Track, ...]
    terminal_reason: str | None

    @property
    def audio(self):
        return bool(self.tracks)

    @property
    def stream_index(self):
        return self.tracks[0].index if self.tracks else None

    @property
    def duration_s(self):
        return Decimal(self.duration_ms) / 1000

    @property
    def size_bytes(self):
        return self.identity[2]


@dataclass(frozen=True)
class Segment:
    index: int
    start_ms: int
    end_ms: int
    stream_index: int


@dataclass(frozen=True)
class NativeAccess:
    account_id: int = field(repr=False)
    actor_id: str = field(repr=False)
    conversation_id: str = field(repr=False)


@dataclass(frozen=True)
class SegmentResult:
    state: str
    reason: str | None
    text: str = field(repr=False)
    cost_usd: Decimal | None
    provider_request_id: str | None
    start_ms: int
    end_ms: int
    segment_sha256: str | None
    elapsed_ms: int
    provider_called: bool


def _identity(fd):
    row = os.fstat(fd)
    return row.st_dev, row.st_ino, row.st_size, row.st_mtime_ns, row.st_ctime_ns


@contextmanager
def _original(path, expected=None):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        raise TransportError("original_unavailable") from None
    try:
        first = _identity(fd)
        if not stat.S_ISREG(os.fstat(fd).st_mode) or first[2] <= 0:
            raise TransportError("invalid_original")
        if expected is not None and first != expected:
            raise TransportError("original_changed")
        yield fd, first
        entry = os.stat(path, follow_symlinks=False)
        if _identity(fd) != first or (entry.st_dev, entry.st_ino) != first[:2]:
            raise TransportError("original_changed")
    finally:
        os.close(fd)


def _ff(fd, tool, args, *, limit, tail_output=False, timeout=1800):
    """Never use the original's path as a URL; keep only bounded diagnostic tails."""
    os.lseek(fd, 0, os.SEEK_SET)
    cmd = ["/usr/bin/" + tool, "-hide_banner"]
    if tool == "ffmpeg":
        cmd += ["-nostdin", "-nostats", "-xerror", "-err_detect", "explode"]
    pos = args.index("INPUT")
    cmd += args[:pos] + ["-protocol_whitelist", "fd", "-fd", str(fd), "-i", "fd:"] + args[pos + 1:]
    out = bytearray()
    err = bytearray()
    try:
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, pass_fds=(fd,))
    except OSError:
        raise TransportError("media_tool_unavailable") from None
    deadline = time.monotonic() + timeout
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(proc.stdout, selectors.EVENT_READ, True)
            sel.register(proc.stderr, selectors.EVENT_READ, False)
            while sel.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TransportError("media_timeout")
                for key, _ in sel.select(remaining):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        sel.unregister(key.fd)
                        continue
                    target = out if key.data else err
                    target.extend(chunk)
                    bound = limit if key.data else 65536
                    if len(target) > bound:
                        if key.data and not tail_output:
                            raise TransportError("media_output_limit")
                        del target[:-bound]
        # Some demuxers report a partial stream on stderr but still return success at EOF.
        if (proc.wait(timeout=max(0.1, deadline - time.monotonic())) != 0
                or b"file ended prematurely" in err.lower() or b"packet corrupt" in err.lower()):
            raise TransportError("media_decode_incomplete")
        return bytes(out), bytes(err)
    except subprocess.TimeoutExpired:
        raise TransportError("media_timeout") from None
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        proc.stdout.close()
        proc.stderr.close()


def _seconds(value):
    try:
        result = Decimal(str(value))
    except (ValueError, InvalidOperation):
        return None
    return result if result.is_finite() else None


def _milliseconds(value):
    return int((value * 1000).to_integral_value(rounding="ROUND_HALF_UP"))


def _audio_track(fd, stream, start):
    index = int(stream["index"])
    rate = int(stream["sample_rate"])
    if rate <= 0 or index < 0:
        raise TransportError("unknown_stream_duration")
    progress, log = _ff(fd, "ffmpeg", ["-v", "info", "-progress", "pipe:1", "INPUT",
                                "-map", f"0:{index}", "-vn", "-sn",
                                "-dn", "-af", "astats=metadata=0:reset=0", "-f", "null", "-"],
                 limit=16384, tail_output=True)
    stats = re.split(rb"\[Parsed_astats_\d+ @ 0x[0-9a-fA-F]+\] Overall", log)
    if len(stats) != 2 or b"progress=end" not in progress:
        raise TransportError("audio_scan_incomplete")
    samples = re.search(rb"Number of samples:\s*(\d+)(?:\.0+)?\s*(?:\r?\n|$)", stats[1])
    peak = re.search(rb"Peak level dB:\s*(\S+)", stats[1])
    if not samples or not peak or int(samples[1]) <= 0:
        raise TransportError("audio_scan_incomplete")
    peak_value = float(peak[1])
    if math.isnan(peak_value) or peak_value == math.inf:
        raise TransportError("audio_scan_incomplete")
    offset = _seconds(stream.get("start_time"))
    start_ms = max(0, _milliseconds((offset if offset is not None else start) - start))
    track = Track(index, start_ms, rate, int(samples[1]), peak_value == -math.inf)
    positions = re.findall(rb"^out_time_us=(\d+)\s*$", progress, re.M)
    if not positions:
        raise TransportError("unknown_stream_duration")
    decoded_end_ms = int(positions[-1]) // 1000
    if abs(decoded_end_ms - (track.start_ms + track.length_ms)) > 250:
        raise TransportError("audio_timeline_discontinuous")
    declared = _seconds(stream.get("duration"))
    if declared is not None and abs(_milliseconds(declared) - track.length_ms) > 1000:
        raise TransportError("audio_timeline_discontinuous")
    return track


def probe_media(path, *, expected_sha256=None, expected_size=None):
    with _original(path) as (fd, identity):
        if expected_size is not None and identity[2] != expected_size:
            raise TransportError("original_changed")
        with os.fdopen(os.dup(fd), "rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if expected_sha256 is not None and digest != expected_sha256:
            raise TransportError("original_changed")
        raw, _ = _ff(fd, "ffprobe", ["-v", "error", "-show_entries",
                       "stream=index,codec_type,sample_rate,start_time,duration:stream_disposition=attached_pic:"
                       "format=format_name,start_time,duration",
                       "-of", "json", "INPUT"], limit=RESPONSE_LIMIT)
        try:
            obj = json.loads(raw)
            streams = obj["streams"]
            if not isinstance(streams, list):
                raise ValueError
            source_format = obj["format"]
            start = _seconds(source_format.get("start_time")) or Decimal(0)
            declared = _seconds(source_format.get("duration"))
            tracks = tuple(_audio_track(fd, s, start) for s in streams if s["codec_type"] == "audio")
            formats = set(source_format["format_name"].split(","))
            still_image = any(fmt.endswith("_pipe") or fmt in {"image2", "image2pipe", "gif", "webp", "apng", "ico"}
                              for fmt in formats)
            video = [s for s in streams if s["codec_type"] == "video" and not still_image
                     and s.get("disposition", {}).get("attached_pic") == 0]
        except (ValueError, OverflowError, TypeError, KeyError):
            raise TransportError("invalid_media") from None
        if tracks:
            last = max(t.start_ms + t.length_ms for t in tracks)
            duration = max(last, _milliseconds(declared) if declared is not None else 0)
            reason = "digital_silence" if all(t.digital_silence for t in tracks) else None
        elif video:
            # One mapping per stream to prevent a healthy cover image masking an empty/corrupt track.
            duration = 0
            for stream in video:
                progress, _ = _ff(fd, "ffmpeg", ["-v", "error", "-progress", "pipe:1", "INPUT",
                                  "-map", f"0:{int(stream['index'])}", "-an", "-sn", "-dn", "-f", "null", "-"],
                                 limit=16384, tail_output=True)
                frames = re.findall(rb"^frame=(\d+)\s*$", progress, re.M)
                times = re.findall(rb"^out_time_us=(\d+)\s*$", progress, re.M)
                if b"progress=end" not in progress or not frames or int(frames[-1]) <= 0:
                    raise TransportError("video_scan_incomplete")
                if not times:
                    raise TransportError("unknown_stream_duration")
                duration = max(duration, int(times[-1]) // 1000)
            if declared is not None and _milliseconds(declared) > duration + 1000:
                raise TransportError("video_scan_incomplete")
            if declared is not None:
                duration = max(duration, _milliseconds(declared))
            if duration <= 0:
                raise TransportError("unknown_stream_duration")
            reason = "no_audio_stream"
        else:
            raise TransportError("no_media_streams")
    return MediaInfo(digest, identity, duration, tracks, reason)


def serialize_media(media):
    return {"version": 1, "source_sha256": media.source_sha256, "identity": list(media.identity),
            "duration_ms": media.duration_ms, "tracks": [asdict(t) for t in media.tracks],
            "terminal_reason": media.terminal_reason}


def restore_media(record):
    try:
        if not isinstance(record, dict) or set(record) != {
            "version", "source_sha256", "identity", "duration_ms", "tracks", "terminal_reason"
        } or type(record["version"]) is not int or record["version"] != 1:
            raise ValueError
        identity = record["identity"]
        if not isinstance(identity, list) or len(identity) != 5 or any(type(n) is not int for n in identity):
            raise ValueError
        if (min(identity[:2]) < 0 or identity[2] <= 0 or not _DIGEST.fullmatch(record["source_sha256"])
                or type(record["duration_ms"]) is not int or record["duration_ms"] <= 0):
            raise ValueError
        if not isinstance(record["tracks"], list):
            raise ValueError
        tracks = tuple(Track(**row) for row in record["tracks"])
        if any(any(type(n) is not int for n in (t.index, t.start_ms, t.rate, t.samples))
               or min(t.index, t.start_ms) < 0 or min(t.rate, t.samples) <= 0
               or t.start_ms + t.length_ms > record["duration_ms"]
               or type(t.digital_silence) is not bool for t in tracks):
            raise ValueError
        if sorted({t.index for t in tracks}) != [t.index for t in tracks]:
            raise ValueError
        reason = "no_audio_stream" if not tracks else (
            "digital_silence" if all(t.digital_silence for t in tracks) else None)
        if reason != record["terminal_reason"]:
            raise ValueError
        return MediaInfo(record["source_sha256"], tuple(identity), record["duration_ms"], tracks, reason)
    except (ValueError, TypeError, KeyError, AttributeError):
        raise TransportError("invalid_saved_media_plan") from None


def plan_segments(media):
    if not isinstance(media, MediaInfo):
        seconds = _seconds(media)
        if seconds is None or seconds <= 0:
            raise TransportError("unknown_stream_duration")
        millis = int((seconds * 1000).to_integral_value(rounding="ROUND_CEILING"))
        tracks = (Track(0, 0, 1000, millis, False),)
    else:
        tracks = media.tracks
    index = 0
    for track in tracks:
        end = track.start_ms + track.length_ms
        for start in range(track.start_ms, end, SEGMENT_MS):
            yield Segment(index, start, min(start + SEGMENT_MS, end), track.index)
            index += 1


def _active_release():
    try:
        name = subprocess.check_output(
            ["/usr/bin/systemctl", "show", "hermes_ext-workspace-gateway.service",
             "--property=WorkingDirectory", "--value"], timeout=4,
            stderr=subprocess.DEVNULL, text=True).strip()
        release = Path(name).resolve(strict=True)
        if (release.parent != RELEASES or not re.fullmatch(r"desk-workspace-task03-1-r\d+", release.name)
                or release.stat().st_uid != 0 or release.stat().st_mode & 0o022):
            raise ValueError
        return release
    except (OSError, ValueError, subprocess.SubprocessError):
        raise TransportError("workspace_runtime_unavailable") from None


@lru_cache(maxsize=1)
def _gateway(release):
    # A running worker belongs to a single release. Do not mix modules across a switchover.
    package = sys.modules.get("workspace_gateway")
    if package and Path(package.__file__).resolve().parent != release / "workspace_gateway":
        raise TransportError("workspace_runtime_changed")
    if str(release) not in sys.path:
        sys.path.insert(0, str(release))
    from workspace_gateway.admission import Admission
    from workspace_gateway.controller_client import VoicePermission
    from workspace_gateway.schema import principal
    from workspace_gateway.settings import HERMES_HOME, worker_config

    config = worker_config(WORKER_CONFIG)
    native = config["native_settings"]
    admission = Admission(Path(config["policy_path"]), HERMES_HOME / "ESTOP",
                          actors=config["actors"], tool_mode=native.tool_mode,
                          execution_enabled=native.execution_enabled)
    return principal, VoicePermission(WORKER_CONFIG, admission), worker_config


def _access(context):
    release = _active_release()
    principal, permission, config_reader = _gateway(release)
    actor = principal({"account_id": context.account_id, "actor_id": context.actor_id})
    permit = permission(actor, context.conversation_id, "voice.transcribe")
    if permit.get("allowed") is not True:
        raise TransportError("source_permission_denied")
    return config_reader(WORKER_CONFIG)["native_settings"]


def authorize_source(account_id, actor_id, conversation_id):
    try:
        _access(NativeAccess(account_id, actor_id, conversation_id))
        return True
    except Exception:
        return False


def get_native_stt_context(account_id, actor_id, conversation_id):
    context = NativeAccess(account_id, actor_id, conversation_id)
    try:
        _access(context)
    except TransportError:
        raise
    except Exception:
        raise TransportError("workspace_authority_unavailable") from None
    return context


def _native_key(settings):
    from workspace_gateway.native_adapter import native_preflight

    native_preflight(settings)
    for path in (settings.code_root, settings.dependency_site_packages):
        if str(path) not in sys.path:
            sys.path.append(str(path))
    from tools.tool_backend_helpers import resolve_provider_secret

    value = resolve_provider_secret("OPENROUTER_API_KEY", "openrouter")
    if not isinstance(value, str) or not value.strip():
        raise TransportError("native_stt_credential_unavailable")
    return value


def _quality(text):
    if str(CONTACT_STORE) not in sys.path:
        sys.path.append(str(CONTACT_STORE))
    return importlib.import_module("stt_text_quality").classify(text)


def _cost(body):
    usage = body.get("usage")
    value = _seconds(usage.get("cost")) if isinstance(usage, dict) else None
    return value if value is not None and value >= 0 else None


def _request_id(value):
    return value if isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9._:-]{1,160}", value) else None


def _outcome(status, body, request_id):
    body = body if isinstance(body, dict) else {}
    receipt_id = _request_id(request_id) or _request_id(body.get("id"))
    cost = _cost(body)
    if status < 200 or status >= 300:
        state = "rejected" if 400 <= status < 500 and status != 408 else "unknown"
        return state, "provider_http_" + str(status), "", cost, receipt_id
    if "error" in body or not isinstance(body.get("text"), str):
        return "unknown", "invalid_provider_response", "", cost, receipt_id
    text = body["text"].strip()
    quality = _quality(text)
    if not quality["recognized_words"]:
        return "partial", quality["reason"], "", cost, receipt_id
    if (body.get("status", "completed") not in ("complete", "completed", "ok", "success")
            or body.get("finish_reason") not in (None, "stop", "completed")
            or body.get("truncated") is True or body.get("partial") is True):
        return "partial", "provider_partial", text, cost, receipt_id
    return "complete", None, text, cost, receipt_id


def _encode(path, media, segment):
    with _original(path, media.identity) as (fd, _):
        # Input seek is relative to the container start. Accurate seek trims preroll on decode.
        length = str(Decimal(segment.end_ms - segment.start_ms) / 1000)
        output, _ = _ff(fd, "ffmpeg", ["-v", "error", "-ss", str(Decimal(segment.start_ms) / 1000),
                         "INPUT", "-map", f"0:{segment.stream_index}", "-t", length, "-af", "atrim=duration=" + length,
                         "-map_metadata", "-1", "-map_chapters", "-1", "-vn", "-sn", "-dn", "-ac", "1",
                         "-ar", "16000", "-c:a", "libmp3lame", "-b:a", "48k", "-write_xing", "0",
                         "-id3v2_version", "0", "-f", "mp3", "pipe:1"], limit=AUDIO_LIMIT, timeout=900)
    if not output:
        raise TransportError("empty_encoded_segment")
    return output


def _https(audio, secret):
    # One explicit POST. http.client does not follow redirects, replay requests, or use proxy env.
    request = json.dumps({"model": MODEL, "input_audio": {
        "data": base64.b64encode(audio).decode("ascii"), "format": "mp3"}},
        separators=(",", ":")).encode("ascii")
    conn = http.client.HTTPSConnection("openrouter.ai", timeout=100)
    try:
        conn.request("POST", "/api/v1/audio/transcriptions", body=request,
                     headers={"Authorization": "Bearer " + secret, "Content-Type": "application/json"})
        response = conn.getresponse()
        data = response.read(RESPONSE_LIMIT + 1)
        if len(data) > RESPONSE_LIMIT:
            raise OSError("provider_response_limit")
        try:
            body = json.loads(data, parse_float=str)
        except (ValueError, UnicodeError):
            body = None
        return response.status, body, response.getheader("x-request-id")
    finally:
        conn.close()


def _send(sock, data, limit):
    if len(data) > limit:
        raise ValueError("frame_size")
    sock.sendall(struct.pack("!I", len(data)) + data)


def _read(sock, size):
    result = bytearray()
    while len(result) < size:
        chunk = sock.recv(min(size - len(result), 65536))
        if not chunk:
            raise EOFError
        result.extend(chunk)
    return bytes(result)


def _recv(sock, limit):
    size = struct.unpack("!I", _read(sock, 4))[0]
    if size > limit:
        raise ValueError("frame_size")
    return _read(sock, size)


def _native_child(descriptor):
    # The credential never leaves the managed interpreter. stdout and stderr are disconnected.
    with socket.socket(fileno=descriptor) as channel:
        channel.settimeout(115)
        try:
            context = NativeAccess(**json.loads(_recv(channel, 4096)))
            audio = _recv(channel, AUDIO_LIMIT)
            key = _native_key(_access(context))
            _send(channel, b"ready", 64)
        except Exception:
            _send(channel, b"unavailable", 64)
            return
        if _recv(channel, 8) != b"go":
            return
        try:
            # Receiving GO only means the database fence has committed; admission can still revoke.
            _access(context)
        except Exception:
            _send(channel, b"denied", 64)
            return
        try:
            response = _outcome(*_https(audio, key))
        except Exception:
            response = ("unknown", "provider_outcome_unknown", "", None, None)
        _send(channel, json.dumps(response, ensure_ascii=False, default=str).encode(), 4 * RESPONSE_LIMIT)


def _call_native(context, audio, before_dispatch):
    try:
        settings = _access(context)
        py = str(settings.python_executable)
    except Exception:
        raise TransportError("source_permission_denied") from None
    caller, child = socket.socketpair()
    with caller, child:
        env = {"HOME": str(settings.hermes_home.parent), "USER": "hermes", "HERMES_HOME": str(settings.hermes_home),
               "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}
        try:
            proc = subprocess.Popen([py, "-I", "-B", str(Path(__file__).resolve()), "--provider-fd",
                                    str(child.fileno())], env=env, pass_fds=(child.fileno(),),
                                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except OSError:
            raise TransportError("managed_runtime_unavailable") from None
        child.close()
        try:
            caller.settimeout(120)
            try:
                _send(caller, json.dumps(asdict(context)).encode(), 4096)
                _send(caller, audio, AUDIO_LIMIT)
                ready = _recv(caller, 64)
            except (OSError, EOFError, ValueError):
                raise TransportError("managed_runtime_unavailable") from None
            if ready != b"ready":
                raise TransportError("native_stt_credential_unavailable")
            # An exception from the caller here leaves the child waiting, with no possible POST.
            if before_dispatch() is False:
                raise TransportError("dispatch_not_authorized")
            try:
                _send(caller, b"go", 8)
                raw = _recv(caller, 4 * RESPONSE_LIMIT)
                if raw == b"denied":
                    return ("rejected", "source_permission_denied", "", None, None), False
                state, reason, text, cost, request_id = json.loads(raw)
                if state not in {"complete", "partial", "rejected", "unknown"} or not isinstance(text, str):
                    raise ValueError
                return (state, reason, text, _seconds(cost), _request_id(request_id)), True
            except (OSError, EOFError, ValueError, TypeError):
                return ("unknown", "provider_outcome_unknown", "", None, None), True
        finally:
            caller.close()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def transcribe_segment(path, media, segment, *, api_key, before_dispatch, model=MODEL, transport=None):
    """Call once after the durable dispatch fence. A missing provider outcome is never retried here.

    For isolated tests transport(audio_bytes, model) returns (HTTP status, body, request_id).
    In service api_key is an opaque NativeAccess for a real Workspace actor.
    """
    begin = time.monotonic()
    if model != MODEL or not callable(before_dispatch):
        raise TransportError("invalid_dispatch_configuration")
    if not isinstance(media, MediaInfo) or not isinstance(segment, Segment):
        raise TransportError("invalid_segment")
    expected = next((s for s in plan_segments(media) if s.index == segment.index), None)
    if segment != expected:
        raise TransportError("invalid_segment")
    track = next(t for t in media.tracks if t.index == segment.stream_index)
    digest = None
    called = False
    if track.digital_silence:
        with _original(path, media.identity):
            outcome = ("no_speech", "digital_silence", "", None, None)
    else:
        if transport is None and not isinstance(api_key, NativeAccess):
            raise TransportError("native_context_required")
        data = _encode(path, media, segment)
        digest = hashlib.sha256(data).hexdigest()
        if transport is None:
            outcome, called = _call_native(api_key, data, before_dispatch)
        else:
            if before_dispatch() is False:
                raise TransportError("dispatch_not_authorized")
            called = True
            try:
                outcome = _outcome(*transport(data, model))
            except Exception:
                outcome = ("unknown", "provider_outcome_unknown", "", None, None)
    return SegmentResult(*outcome, segment.start_ms, segment.end_ms, digest,
                         int((time.monotonic() - begin) * 1000), called)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--provider-fd" or not sys.argv[2].isdecimal():
        raise SystemExit(2)
    with suppress(OSError, EOFError, ValueError):
        _native_child(int(sys.argv[2]))
