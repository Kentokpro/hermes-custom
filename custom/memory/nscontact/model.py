"""One isolated Codex Responses request, with explicit evidence and no retries.

No import of Hermes Agent, auxiliary router, SessionDB, skills or memory occurs
here. The two known Codex wire details are deliberately shared semantically:
the approved -900k alias is removed only at the transport boundary; completed
streams with output=null are reconstructed from completed output items.
"""
from __future__ import annotations

import hashlib
import http.client
import json
import math
import base64
import functools
import os
import re
import tempfile
import time
import types
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Callable, Iterable, Mapping, Protocol
from urllib.parse import urlsplit

from .credentials import CODEX_BASE_URL, CodexCredentials, CredentialError, HermesAuthFile

MODEL_ALIAS = "gpt-6-luna-900k"
WIRE_MODEL = "gpt-6-luna"
REASONING_EFFORT = "high"
PROVIDER = "openai-codex"
MODES = frozenset({"primary", "secondary", "reply"})


@dataclass(frozen=True)
class ModelProfile:
    """An explicitly selected backend profile; never an automatic fallback."""
    model: str = MODEL_ALIAS
    reasoning: str = REASONING_EFFORT

    def validate(self):
        if not isinstance(self.model, str) or not isinstance(self.reasoning, str):
            raise ValueError("model_profile_mismatch")
        if (self.model, self.reasoning) not in {
                (MODEL_ALIAS, REASONING_EFFORT), ("gpt-6.1-terra-900k", "low")}:
            raise ValueError("model_profile_mismatch")

    @property
    def wire_model(self):
        self.validate()
        return self.model.removesuffix("-900k")

    def validate_mode(self, mode):
        self.validate()
        if mode not in MODES:
            raise ValueError("model_mode_invalid")
        if mode == "reply" and self != ModelProfile():
            raise ValueError("reply_profile_must_remain_luna_high")


def _canonical(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _identifier(value: object, default: str = "provider_error") -> str:
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", value) else default


def _public_header(value: object) -> str | None:
    """Keep only bounded protocol metadata, never arbitrary headers/cookies."""
    return value if isinstance(value, str) and len(value) <= 256 and all(32 <= ord(c) < 127 for c in value) else None


def _http_date(value: object, now_utc: datetime) -> datetime | None:
    """Parse the three RFC 9110 HTTP-date forms, always as UTC.

    email.utils also accepts mail dates with arbitrary/missing time zones;
    those are not HTTP dates. Only the obsolete asctime form omits GMT.
    """
    if not isinstance(value, str) or len(value) > 256:
        return None
    value = value.strip(" \t")
    short_day = r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)"
    month = r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)"
    clock = r"[0-9]{2}:[0-9]{2}:[0-9]{2}"
    imf = rf"{short_day}, [0-9]{{2}} {month} [0-9]{{4}} {clock} GMT"
    obsolete = re.fullmatch(
        rf"(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), "
        rf"[0-9]{{2}}-{month}-([0-9]{{2}}) {clock} GMT", value)
    asctime = rf"{short_day} {month} (?:[0-9]{{2}}| [0-9]) {clock} [0-9]{{4}}"
    if not (re.fullmatch(imf, value) or obsolete or re.fullmatch(asctime, value)):
        return None
    try:
        parsed = parsedate_to_datetime(value)
        if obsolete:
            # Unlike the email parser's fixed 1969 cutoff, HTTP uses a rolling
            # fifty-year rule for obsolete two-digit years (RFC 9110 §5.6.7).
            year = now_utc.year // 100 * 100 + int(obsolete[1])
            if year < now_utc.year - 50:
                year += 100
            parsed = parsed.replace(year=year)
            future = (now_utc.year + 50, now_utc.month, now_utc.day,
                      now_utc.hour, now_utc.minute, now_utc.second)
            if (parsed.year, parsed.month, parsed.day, parsed.hour, parsed.minute, parsed.second) > future:
                parsed = parsed.replace(year=year - 100)
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None


def _retry_after_seconds(value: object, *, now: float, response_date: object = None) -> float | None:
    """Return a finite provider delay without performing or authorizing a retry.

    RFC 9110 §10.2.3 permits delay-seconds or HTTP-date. For a date, taking the
    later of the local-clock and server-Date intervals avoids retrying early
    when either clock is skewed. Invalid Date falls back to the injected UTC
    clock. No arbitrary cooldown cap changes the established retry policy.
    """
    if not isinstance(value, str) or len(value) > 256 or type(now) not in (int, float):
        return None
    value = value.strip(" \t")
    try:
        if not math.isfinite(now):
            return None
        now_utc = datetime.fromtimestamp(now, timezone.utc)
        maximum = (datetime.max.replace(tzinfo=timezone.utc) - now_utc).total_seconds()
        if re.fullmatch(r"[0-9]+", value):
            seconds = int(value)
        else:
            deadline = _http_date(value, now_utc)
            if deadline is None:
                return None
            seconds = max(0.0, (deadline - now_utc).total_seconds())
            origin = _http_date(response_date, now_utc)
            if origin is not None:
                seconds = max(seconds, (deadline - origin).total_seconds())
        # Bound by a representable timestamp, not by a new product time limit.
        # Huge numeric headers must not overflow PostgreSQL interval arithmetic.
        return float(seconds) if 0 <= seconds <= maximum else None
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _integer(value: object, name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(name + "_invalid")
    return value


@dataclass(frozen=True)
class TokenCount:
    count: int
    method: str


@functools.lru_cache(maxsize=1)
def _offline_o200k_encoding():
    """Build the installed tokenizer using only a verified local vocabulary.

    tiktoken.get_encoding() may fetch/cache missing files. A private copy of
    the installed constructor gets a cache-only loader, avoiding that network
    side effect without patching shared globals in another thread.
    """
    import tiktoken
    from tiktoken_ext import openai_public
    constructor = openai_public.o200k_base
    if "load_tiktoken_bpe" not in constructor.__globals__:
        raise ValueError("tokenizer_constructor_unsupported")

    def read_cached_bpe(url, expected_hash=None):
        if not expected_hash or not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
            raise ValueError("tokenizer_vocabulary_hash_missing")
        directory = os.environ.get("TIKTOKEN_CACHE_DIR", os.environ.get("DATA_GYM_CACHE_DIR", str(Path(tempfile.gettempdir()) / "data-gym-cache")))
        if not directory:
            raise ValueError("tokenizer_cache_disabled")
        path = Path(directory) / hashlib.sha1(url.encode()).hexdigest()
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != expected_hash:
            raise ValueError("tokenizer_vocabulary_hash_mismatch")
        return {base64.b64decode(token): int(rank) for token, rank in (line.split() for line in data.splitlines() if line)}

    namespace = dict(constructor.__globals__)
    namespace["load_tiktoken_bpe"] = read_cached_bpe
    isolated = types.FunctionType(constructor.__code__, namespace, constructor.__name__, constructor.__defaults__, constructor.__closure__)
    return tiktoken.Encoding(**isolated())


def count_tokens(instructions: str, input_text: str) -> TokenCount:
    """Count the complete text input, never label an estimate as provider usage.

    UTF-8 bytes are a deliberately conservative fallback for byte-based BPE.
    Framing and any tokenizer mismatch are still covered by the explicit margin.
    No network/package installation is attempted by this function.
    """
    if not isinstance(instructions, str) or not isinstance(input_text, str):
        raise ValueError("token_input_invalid")
    try:
        encoding = _offline_o200k_encoding()
        n = len(encoding.encode(instructions, disallowed_special=()))
        n += len(encoding.encode(input_text, disallowed_special=())) + 32
        return TokenCount(n, "tiktoken_o200k_base_estimate_plus_32_framing")
    except Exception:
        # A missing local tokenizer cache must not trigger a model or let an
        # unavailable estimator silently become zero tokens.
        return TokenCount(len(instructions.encode("utf-8")) + len(input_text.encode("utf-8")) + 32,
                          "utf8_byte_upper_bound_tokenizer_unavailable_plus_32_framing")


def count_input_tokens(instructions: str, input_text: str) -> tuple[int, str]:
    measured = count_tokens(instructions, input_text)
    return measured.count, measured.method


@dataclass(frozen=True)
class ModelRequest:
    mode: str
    instructions: str = field(repr=False)
    input_text: str = field(repr=False)
    request_id: str
    input_tokens: int
    input_tokens_method: str

    def validate(self) -> None:
        if self.mode not in MODES:
            raise ValueError("model_mode_invalid")
        if not isinstance(self.instructions, str) or not self.instructions.strip():
            raise ValueError("instructions_missing")
        if not isinstance(self.input_text, str) or not self.input_text.strip():
            raise ValueError("model_input_missing")
        if _identifier(self.request_id, "") != self.request_id or not self.request_id:
            raise ValueError("request_id_invalid")
        _integer(self.input_tokens, "input_tokens", minimum=1)
        if not isinstance(self.input_tokens_method, str) or not self.input_tokens_method.strip():
            raise ValueError("input_tokens_method_missing")


@dataclass(frozen=True)
class ModelLimits:
    """Catalog facts plus explicit application budget semantics.

    conservative_total: treat the effective declared ceiling as a total ceiling
    and reserve locally, without asserting what the provider already reserves.
    available_input_budget: caller has separately established an input budget;
    do not subtract output or margin from that value for a second time.
    """

    context_window: int
    max_context_window: int | None
    effective_context_window: int
    source: str
    fetched_at: str
    route_key: str
    output_reserve: int
    safety_margin: int
    budget_semantics: str = "conservative_total"
    available_input_budget: int | None = None
    total_context_window: int | None = None
    route_input_limit: int | None = None
    reasoning_supported: tuple[str, ...] = ("high",)
    default_reasoning: str | None = None
    requested_model: str | None = None
    reasoning_effort: str | None = None

    def validate(self) -> None:
        for name in ("context_window", "effective_context_window"):
            _integer(getattr(self, name), name, minimum=1)
        for name in ("output_reserve", "safety_margin"):
            _integer(getattr(self, name), name)
        for name in ("max_context_window", "available_input_budget", "total_context_window", "route_input_limit"):
            value = getattr(self, name)
            if value is not None:
                _integer(value, name, minimum=1)
        if self.max_context_window and self.effective_context_window > self.max_context_window:
            raise ValueError("effective_window_exceeds_catalog_max")
        if self.budget_semantics not in ("conservative_total", "available_input_budget"):
            raise ValueError("budget_semantics_invalid")
        if self.budget_semantics == "available_input_budget":
            if self.available_input_budget is None or self.available_input_budget > self.effective_context_window:
                raise ValueError("available_input_budget_invalid")
        elif self.available_input_budget is not None:
            raise ValueError("available_input_budget_requires_explicit_semantics")
        profile = ModelProfile(self.requested_model or MODEL_ALIAS,
                               self.reasoning_effort or REASONING_EFFORT)
        profile.validate()
        if profile.reasoning not in self.reasoning_supported:
            raise ValueError("reasoning_" + profile.reasoning + "_not_supported")
        if profile.model == "gpt-6.1-terra-900k" and self.effective_context_window < 872_000:
            raise ValueError("compression_large_context_not_available")
        if not self.source or not self.route_key:
            raise ValueError("model_limit_provenance_missing")
        try:
            parsed = datetime.fromisoformat(self.fetched_at.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                raise ValueError
        except (TypeError, ValueError):
            raise ValueError("model_limit_timestamp_invalid") from None

    @property
    def input_budget(self) -> int:
        self.validate()
        if self.budget_semantics == "available_input_budget":
            # The supplied value already includes its own reserves. Independent
            # total/route ceilings still apply; only their own reserves are
            # deducted, never a second deduction from this available budget.
            candidates = [int(self.available_input_budget)]
        else:
            candidates = [self.effective_context_window - self.output_reserve - self.safety_margin]
        if self.total_context_window is not None:
            candidates.append(self.total_context_window - self.output_reserve - self.safety_margin)
        if self.route_input_limit is not None:
            candidates.append(self.route_input_limit - self.safety_margin)
        return min(candidates)

    def fits(self, input_tokens: int) -> bool:
        return _integer(input_tokens, "input_tokens") <= self.input_budget

    def needs_secondary(self, input_tokens: int) -> bool:
        _integer(input_tokens, "input_tokens")
        self.validate()
        if self.budget_semantics == "available_input_budget":
            return input_tokens >= .90 * self.input_budget
        ceiling = min(self.effective_context_window, self.total_context_window or self.effective_context_window)
        return (input_tokens + self.output_reserve + self.safety_margin >= .90 * ceiling
                or (self.route_input_limit is not None and input_tokens + self.safety_margin >= self.route_input_limit))


@dataclass(frozen=True)
class ModelUsage:
    input_tokens: int | None = None
    output_tokens: int | None = None
    reasoning_tokens: int | None = None
    cached_input_tokens: int | None = None
    total_tokens: int | None = None


@dataclass(frozen=True)
class ModelResult:
    text: str = field(repr=False)
    status: str
    response_id: str | None
    requested_model: str
    wire_model: str
    returned_model: str | None
    reasoning_effort: str
    usage: ModelUsage
    finish_reason: str
    request_hash: str
    elapsed_seconds: float
    dispatched: bool
    retryable: bool
    error_code: str | None = None
    provider_request_id: str | None = None
    http_status: int | None = None
    retry_after_seconds: float | None = None
    protocol_events: int = 0
    route_key: str | None = None
    limits_source: str | None = None
    http_content_type: str | None = None
    http_content_encoding: str | None = None
    http_content_type_values: tuple[str, ...] = ()
    wire_response_format: str | None = None
    transport_phase: str | None = None
    transport_error_type: str | None = None
    transport_timings: dict[str, float] | None = None
    http_send_started: bool | None = None

    @property
    def publishable(self) -> bool:
        return self.status == "completed" and bool(self.text.strip())

    def to_dict(self, *, include_text: bool = False) -> dict:
        result = asdict(self)
        if not include_text:
            result.pop("text")
        result["publishable"] = self.publishable
        result["completed"] = self.publishable
        result["outcome_known"] = self.status in {"completed", "incomplete", "failed", "not_sent"}
        result["request_rejected"] = (self.status == "failed" and self.http_status is not None
                                      and 400 <= self.http_status < 500 and self.http_status not in {408, 409})
        return result


class DispatchDenied(RuntimeError):
    def __init__(self, code: str, *, retryable=False):
        self.code = _identifier(code, 'dispatch_guard_denied')
        # Only explicit backend conditions known before HTTP may request a
        # bounded retry. A changed metadata ticket needs fresh validation;
        # it does not prove that the saved input itself should be cancelled.
        self.retryable = retryable is True and self.code in {
            'worker_draining', 'sources_changed_during_preparation',
            'sources_changed_after_preparation', 'source_ticket_query_temporary_failure',
            # These are explicit reversible permission switches observed by
            # the backend before HTTP. The next admission must pass live
            # guards again; this whitelist never authorizes a send while OFF.
            'contact_handler_disabled', 'compression_paused', 'contact_access_disabled',
            'contact_handler_paused', 'external_gate_off',
        }
        super().__init__(self.code)


class TransportFailure(RuntimeError):
    def __init__(self, code: str, *, dispatched: bool):
        super().__init__(code)
        self.code, self.dispatched = code, dispatched
        self.transport_owner = None
        self.diagnostics = None


class ResponseStream(Protocol):
    status: int
    headers: Mapping[str, str]
    def iter_lines(self) -> Iterable[bytes]: ...
    def read(self, max_bytes: int) -> bytes: ...
    def close(self) -> None: ...


class Transport(Protocol):
    def open(self, method: str, url: str, headers: Mapping[str, str], body: bytes | None,
             timeout: float, before_dispatch: Callable[[], None] | None = None) -> ResponseStream: ...


class _HTTPStream:
    def __init__(self, connection, response, sock, deadline: float, diagnostics=None):
        self.connection, self.response, self.sock, self.deadline = connection, response, sock, deadline
        self.status = response.status
        self.diagnostics = diagnostics
        self.stream_started = time.monotonic()
        pairs = response.getheaders()
        self.headers = {k.lower(): v for k, v in pairs}
        self.header_values = {}
        for name, value in pairs:
            self.header_values.setdefault(name.lower(), []).append(value)

    def _failure(self, code, error=None):
        failure = TransportFailure(code, dispatched=True)
        diagnostic = self.diagnostics or {}
        timings = dict(diagnostic.get('timings') or {})
        timings['response_stream_seconds'] = round(max(0.0,time.monotonic()-self.stream_started),6)
        failure.diagnostics = dict(diagnostic, phase='response_stream',
            error_type=_identifier(type(error).__name__,'') or None if error else None,
            timings=timings, http_send_started=True)
        return failure

    def _remaining(self) -> None:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise self._failure("transport_deadline")
        self.sock.settimeout(remaining)

    def iter_lines(self):
        while True:
            self._remaining()
            try:
                line = self.response.readline(16 * 1024 * 1024 + 1)
            except (OSError, http.client.HTTPException) as exc:
                raise self._failure("stream_interrupted",exc) from None
            if not line:
                break
            if len(line) > 16 * 1024 * 1024:
                raise self._failure("stream_line_too_large")
            yield line

    def read(self, max_bytes: int) -> bytes:
        self._remaining()
        try:
            value = self.response.read(max_bytes + 1)
        except (OSError, http.client.HTTPException) as exc:
            raise self._failure("response_interrupted",exc) from None
        if len(value) > max_bytes:
            raise self._failure("response_too_large")
        return value

    def close(self):
        self.response.close()
        self.connection.close()


class HTTPSOneShotTransport:
    """TLS with platform verification; no redirect, proxy discovery or retry.

    One connection belongs to one attempt. Its deadline spans connect, upload,
    headers and SSE, and is tightened before each blocking stream read.

    The final database gate has a separate five-second ceiling. A late gate
    is refused before any HTTP byte instead of sending through an old idle
    connection. This does not retry or reconnect, and does not assert a
    provider timeout. Full source preparation belongs before this transport.
    """
    DISPATCH_GUARD_BUDGET_SECONDS = 5.0
    def open(self, method, url, headers, body, timeout, before_dispatch=None):
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.username or parsed.password or parsed.fragment:
            raise TransportFailure("transport_route_invalid", dispatched=False)
        started = time.monotonic()
        deadline = started + timeout
        conn = http.client.HTTPSConnection(parsed.hostname, parsed.port or 443, timeout=timeout)
        dispatched = False
        phase = 'tls_connect'
        timings = {}
        phase_started = started

        def elapsed(since):
            return round(max(0.0, time.monotonic() - since), 6)

        def next_phase(name):
            nonlocal phase, phase_started
            timings[phase + '_seconds'] = elapsed(phase_started)
            phase, phase_started = name, time.monotonic()

        def diagnostic(error=None):
            return {'phase': phase, 'error_type': _identifier(type(error).__name__, '') or None if error else None,
                'timings': dict(timings, **{phase + '_seconds': elapsed(phase_started),
                    'total_open_seconds': elapsed(started)}),
                'http_send_started': dispatched}

        def failure(code, error=None):
            value = TransportFailure(code, dispatched=dispatched)
            value.transport_owner = self
            value.diagnostics = diagnostic(error)
            return value
        try:
            conn.connect()
            sock = conn.sock
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise failure("transport_deadline")
            sock.settimeout(remaining)
            next_phase('dispatch_guard')
            if before_dispatch is not None:
                before_dispatch()
            # A lock wait or slow final fingerprint must not recreate the old
            # TLS -> long source validation -> broken connection failure mode.
            # A durable intent alone does not mean HTTP was sent: this exact
            # transport still proves http_send_started=False at this boundary.
            if elapsed(phase_started) > self.DISPATCH_GUARD_BUDGET_SECONDS:
                raise failure('transport_dispatch_guard_deadline')
            # Recheck the original end-to-end deadline before the first HTTP
            # byte. Never reconnect or retry this attempt in the transport.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise failure("transport_deadline")
            sock.settimeout(remaining)
            # Set before the first HTTP byte; failures from this point may have
            # reached the provider, even if no response headers arrived locally.
            dispatched = True
            next_phase('http_request')
            target = parsed.path or "/"
            if parsed.query:
                target += "?" + parsed.query
            conn.request(method, target, body=body, headers=dict(headers))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise failure("transport_deadline")
            sock.settimeout(remaining)
            next_phase('response_headers')
            response = conn.getresponse()
            next_phase('response_stream')
            return _HTTPStream(conn, response, sock, deadline, diagnostic())
        except DispatchDenied as exc:
            exc.transport_owner = self
            exc.diagnostics = diagnostic(exc)
            conn.close()
            raise
        except TransportFailure:
            conn.close()
            raise
        except (OSError, http.client.HTTPException, ValueError) as exc:
            conn.close()
            raise failure("transport_connection_failed", exc) from None
        except Exception:
            # A backend guard failure is not a submitted request. Never include
            # its exception string (which could contain SQL or private content).
            conn.close()
            if not dispatched:
                raise DispatchDenied("dispatch_guard_failed") from None
            raise failure("transport_failed") from None


class ProtocolFailure(ValueError):
    pass


def _sse_events(lines: Iterable[bytes]) -> Iterable[dict]:
    data: list[str] = []
    size = 0
    for raw in lines:
        try:
            line = raw.decode("utf-8", errors="strict").rstrip("\r\n") if isinstance(raw, bytes) else raw.rstrip("\r\n")
        except UnicodeError:
            raise ProtocolFailure("stream_invalid_utf8") from None
        if not line:
            if data:
                payload = "\n".join(data)
                data, size = [], 0
                if payload == "[DONE]":
                    yield {"type": "_sse_done"}
                    continue
                try:
                    value = json.loads(payload)
                except ValueError:
                    raise ProtocolFailure("stream_invalid_json") from None
                if not isinstance(value, dict):
                    raise ProtocolFailure("stream_invalid_event")
                yield value
        elif line.startswith("data:"):
            chunk = line[5:]
            if chunk.startswith(" "):
                chunk = chunk[1:]
            size += len(chunk)
            if size > 16 * 1024 * 1024:
                raise ProtocolFailure("stream_event_too_large")
            data.append(chunk)
        elif line.startswith(":") or line.startswith(("event:", "id:", "retry:")):
            continue
        else:
            raise ProtocolFailure("stream_invalid_sse")
    # An unterminated final event is not a confirmed protocol boundary.
    if data:
        raise ProtocolFailure("stream_truncated_event")


def _usage(value: object) -> ModelUsage:
    if not isinstance(value, dict):
        return ModelUsage()
    def number(container, key):
        item = container.get(key) if isinstance(container, dict) else None
        return item if isinstance(item, int) and not isinstance(item, bool) and item >= 0 else None
    return ModelUsage(number(value, "input_tokens"), number(value, "output_tokens"),
                      number(value.get("output_tokens_details"), "reasoning_tokens"),
                      number(value.get("input_tokens_details"), "cached_tokens"), number(value, "total_tokens"))


def _output_text(items: list[dict]) -> tuple[str, bool, bool]:
    result = []
    refusal = unexpected = False
    for item in items:
        kind = item.get("type")
        if kind == "reasoning":
            continue
        if kind != "message" or item.get("role", "assistant") != "assistant":
            unexpected = True
            continue
        if item.get("status") not in (None, "completed"):
            unexpected = True
        content = item.get("content")
        if not isinstance(content, list):
            unexpected = True
            continue
        for part in content:
            if not isinstance(part, dict):
                unexpected = True
            elif part.get("type") == "refusal":
                refusal = True
            elif part.get("type") == "output_text" and isinstance(part.get("text"), str):
                result.append(part["text"])
            else:
                unexpected = True
    return "".join(result), refusal, unexpected


class _StreamEvidence:
    def __init__(self):
        self.response_id = None
        self.returned_model = None
        self.usage = ModelUsage()
        self.items: dict[int, dict] = {}
        self.deltas: list[str] = []
        self.final = None
        self.events = 0
        self.sequence = None
        self.protocol_error = None
        self.refusal = False

    def partial_text(self) -> str:
        if isinstance(self.final, dict):
            items = self.final.get("output")
            if isinstance(items, list) and all(isinstance(item, dict) for item in items):
                text, _, _ = _output_text(items)
                if text:
                    return text
        text, _, _ = _output_text([self.items[k] for k in sorted(self.items)])
        return text or "".join(self.deltas)

    def consume(self, event: dict) -> None:
        self.events += 1
        sequence = event.get("sequence_number")
        if sequence is not None:
            if not isinstance(sequence, int) or isinstance(sequence, bool):
                raise ProtocolFailure("stream_sequence_invalid")
            if self.sequence is not None and sequence != self.sequence + 1:
                raise ProtocolFailure("stream_sequence_gap_or_duplicate")
            self.sequence = sequence
        kind = event.get("type")
        response = event.get("response")
        if isinstance(response, dict):
            rid = response.get("id")
            if isinstance(rid, str):
                if self.response_id and rid != self.response_id:
                    raise ProtocolFailure("stream_response_id_changed")
                self.response_id = rid
            model = response.get("model")
            if isinstance(model, str):
                if self.returned_model and model != self.returned_model:
                    raise ProtocolFailure("stream_model_changed")
                self.returned_model = model
            if isinstance(response.get("usage"), dict):
                self.usage = _usage(response["usage"])
        if kind == "response.output_item.done":
            index = event.get("output_index")
            item = event.get("item")
            if not isinstance(index, int) or isinstance(index, bool) or index < 0 or not isinstance(item, dict):
                raise ProtocolFailure("stream_output_item_invalid")
            if index in self.items:
                raise ProtocolFailure("stream_output_item_duplicate")
            self.items[index] = item
        elif kind == "response.output_text.delta":
            delta = event.get("delta")
            if not isinstance(delta, str):
                raise ProtocolFailure("stream_text_delta_invalid")
            self.deltas.append(delta)
        elif kind in ("response.refusal.delta", "response.refusal.done"):
            self.refusal = True
        elif kind in ("response.completed", "response.incomplete", "response.failed"):
            if not isinstance(response, dict):
                raise ProtocolFailure("stream_final_response_missing")
            if self.final is not None:
                raise ProtocolFailure("stream_multiple_final_events")
            self.final = response
            self.final = {**response, "_event_type": kind}
        elif kind == "error":
            self.final = {"status": "failed", "error": event.get("error", event), "_event_type": "error"}
        elif kind == "_sse_done" and self.final is None:
            raise ProtocolFailure("stream_done_without_final")


def _returned_model_matches(value: str | None, wire_model: str = WIRE_MODEL) -> bool:
    # The base slug or a dated snapshot of the exact Luna family is evidence of
    # the selected route; another model or the local alias on wire is not.
    return value is None or value == wire_model or bool(re.fullmatch(re.escape(wire_model) + r"-\d{4}-\d{2}-\d{2}", value))


class CodexAdapter:
    def __init__(self, credentials: Callable[[], CodexCredentials] | None = None, *,
                 transport: Transport | None = None, timeout: float = 3600,
                 allowed_base_urls: tuple[str, ...] = (CODEX_BASE_URL,),
                 limits_max_age_seconds: float = 3600,
                 wall_clock: Callable[[], float] = time.time,
                 monotonic: Callable[[], float] = time.monotonic,
                 token_counter: Callable[[str, str], TokenCount] = count_tokens,
                 profile: ModelProfile | None = None):
        if not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("model_timeout_invalid")
        if not math.isfinite(limits_max_age_seconds) or limits_max_age_seconds <= 0:
            raise ValueError("limits_max_age_invalid")
        self.credentials = credentials or HermesAuthFile().load
        self.transport = transport or HTTPSOneShotTransport()
        self.timeout = float(timeout)
        self.allowed_base_urls = allowed_base_urls
        self.limits_max_age_seconds = limits_max_age_seconds
        self.wall_clock, self.monotonic = wall_clock, monotonic
        self.token_counter = token_counter
        self.profile = profile or ModelProfile()
        self.profile.validate()

    @classmethod
    def from_config(cls, config: Mapping, **overrides):
        """Only a trusted backend configuration; never fields from a contact."""
        profile = ModelProfile(config.get("model", MODEL_ALIAS),
                               config.get("reasoning_effort", REASONING_EFFORT))
        profile.validate()
        if config.get("provider", PROVIDER) != PROVIDER:
            raise ValueError("provider_profile_mismatch")
        allowed = tuple(config.get("allowed_base_urls", (CODEX_BASE_URL,)))
        source = HermesAuthFile(Path(config.get("auth_file", "/opt/hermes-profile/auth.json")),
                                config.get("credential_id"), allowed)
        return cls(credentials=source.load, timeout=config.get("timeout_seconds", 3600),
                   allowed_base_urls=allowed,
                   limits_max_age_seconds=config.get("limits_max_age_seconds", 3600), profile=profile, **overrides)

    @staticmethod
    def wire_payload(request: ModelRequest, profile: ModelProfile | None = None) -> dict:
        request.validate()
        profile = profile or ModelProfile()
        profile.validate_mode(request.mode)
        return {
            "model": profile.wire_model,
            "instructions": request.instructions,
            "input": [{"role": "user", "content": [{"type": "input_text", "text": request.input_text}]}],
            "reasoning": {"effort": profile.reasoning},
            "store": False,
            "stream": True,
        }

    def request_payload(self, request: ModelRequest) -> dict:
        return self.wire_payload(request, self.profile)

    def fetch_limits(self, *, output_reserve: int, safety_margin: int,
                     budget_semantics: str = "conservative_total", available_input_budget: int | None = None,
                     total_context_window: int | None = None, route_input_limit: int | None = None) -> ModelLimits:
        """Exactly one catalog GET, no account fallback and no metadata writes."""
        credential = self.credentials()
        credential.validate(now=self.wall_clock(), allowed_base_urls=self.allowed_base_urls)
        headers = credential.headers()
        headers["Accept"] = "application/json"
        stream = self.transport.open("GET", credential.base_url + "/models?client_version=99.0.0",
                                     headers, None, min(self.timeout, 30))
        try:
            if stream.status != 200:
                raise ValueError("catalog_http_" + str(stream.status))
            try:
                data = json.loads(stream.read(8 * 1024 * 1024))
            except (ValueError, UnicodeError):
                raise ValueError("catalog_invalid_json") from None
        finally:
            stream.close()
        rows = data.get("models", data.get("data")) if isinstance(data, dict) else data
        if not isinstance(rows, list):
            raise ValueError("catalog_models_missing")
        matches = [row for row in rows if isinstance(row, dict) and (row.get("slug") or row.get("id")) == self.profile.wire_model]
        if len(matches) != 1:
            raise ValueError("catalog_model_missing_or_duplicate")
        row = matches[0]
        standard = _integer(row.get("context_window"), "catalog_context_window", minimum=1)
        maximum = row.get("max_context_window")
        if maximum is not None:
            _integer(maximum, "catalog_max_context_window", minimum=1)
        # Same guarded opt-in as installed Hermes. A genuinely changed standard
        # value must not be arbitrarily overridden with 900k.
        effective = min(900_000, maximum) if standard == 272_000 and maximum else standard
        # The owner explicitly authorized Terra's advertised larger window.
        # This is the observed Terra standard, not an arbitrary replacement of
        # an unknown future catalog value. The advertised maximum is mandatory.
        if self.profile.model == "gpt-6.1-terra-900k" and standard == 500_000 and maximum:
            effective = min(900_000, maximum)
        if standard == 272_000 and maximum is None:
            # Missing current-account evidence does not manufacture a 900k cap.
            effective = standard
        if maximum:
            effective = min(effective, maximum)
        levels = row.get("supported_reasoning_levels", [])
        levels = tuple(x if isinstance(x, str) else x.get("effort") for x in levels if isinstance(x, (str, dict)))
        result = ModelLimits(standard, maximum, effective, "live_codex_catalog+explicit_application_budget",
                             datetime.fromtimestamp(self.wall_clock(), timezone.utc).isoformat(),
                             credential.route_key, output_reserve, safety_margin, budget_semantics,
                             available_input_budget, total_context_window, route_input_limit,
                             levels, row.get("default_reasoning_level"), self.profile.model, self.profile.reasoning)
        result.validate()
        return result

    def generate(self, request: ModelRequest, limits: ModelLimits, *,
                 before_dispatch: Callable[[], bool | None] | None = None) -> ModelResult:
        started = self.monotonic()
        evidence = _StreamEvidence()
        request_hash = ""
        dispatched = False
        stream = None
        status_code = None
        provider_request_id = None
        retry_after = None
        http_content_type = http_content_encoding = wire_response_format = None
        http_content_type_values: tuple[str, ...] = ()
        transport_info = {}

        def result(status, reason, *, text=None, retryable=False):
            return ModelResult(evidence.partial_text() if text is None else text, status, evidence.response_id,
                               self.profile.model, self.profile.wire_model, evidence.returned_model, self.profile.reasoning,
                               evidence.usage, reason, request_hash, max(0.0, self.monotonic() - started),
                               dispatched, retryable, None if status == "completed" else reason,
                               provider_request_id, status_code, retry_after, evidence.events,
                               getattr(limits, "route_key", None), getattr(limits, "source", None),
                               http_content_type, http_content_encoding, http_content_type_values,
                               wire_response_format,
                               transport_info.get('phase'), transport_info.get('error_type'),
                               transport_info.get('timings'), transport_info.get('http_send_started'))
        try:
            request.validate()
            payload = _canonical(self.request_payload(request))
            request_hash = hashlib.sha256(payload).hexdigest()
            measured = self.token_counter(request.instructions, request.input_text)
            if (request.input_tokens != measured.count or request.input_tokens_method != measured.method):
                return result("not_sent", "input_token_accounting_mismatch")
            limits.validate()
            limits_profile = ModelProfile(limits.requested_model or MODEL_ALIAS,
                                          limits.reasoning_effort or REASONING_EFFORT)
            if limits_profile != self.profile:
                return result("not_sent", "model_limits_profile_mismatch")
            age = self.wall_clock() - datetime.fromisoformat(limits.fetched_at.replace("Z", "+00:00")).timestamp()
            if age < -60 or age > self.limits_max_age_seconds:
                return result("not_sent", "model_limits_stale")
            if not limits.fits(request.input_tokens):
                return result("not_sent", "model_input_exceeds_budget")
            credential = self.credentials()
            credential.validate(now=self.wall_clock(), allowed_base_urls=self.allowed_base_urls)
            if credential.route_key != limits.route_key:
                return result("not_sent", "model_limits_route_mismatch")

            def guarded_dispatch():
                nonlocal dispatched
                # This callback is invoked by the real transport after TLS and
                # immediately before sending HTTP. It may re-check policy/OFF,
                # lease and atomically record the attempt's dispatch intent.
                if before_dispatch is not None:
                    try:
                        allowed = before_dispatch()
                    except DispatchDenied:
                        raise
                    except Exception:
                        raise DispatchDenied("dispatch_guard_failed") from None
                    if allowed is False:
                        raise DispatchDenied("dispatch_guard_denied")
                dispatched = True

            stream = self.transport.open("POST", credential.base_url + "/responses", credential.headers(),
                                         payload, self.timeout, before_dispatch=guarded_dispatch)
            # Receiving a stream is evidence of possible submission even if an
            # injected transport violated the required dispatch callback.
            dispatched = True
            if type(self.transport) is HTTPSOneShotTransport and type(stream) is _HTTPStream:
                transport_info = stream.diagnostics or {}
            status_code = stream.status
            headers = {str(k).lower(): v for k, v in stream.headers.items()}
            http_content_type = _public_header(headers.get("content-type"))
            http_content_encoding = _public_header(headers.get("content-encoding"))
            values = getattr(stream, "header_values", {}).get("content-type", [headers.get("content-type")])
            http_content_type_values = tuple(value for value in values if _public_header(value) is not None)
            provider_request_id = _identifier(headers.get("x-request-id"), "") or None
            retry_after = _retry_after_seconds(headers.get("retry-after"),
                now=self.wall_clock(), response_date=headers.get("date"))
            if stream.status != 200:
                # HTTP 5xx can occur after execution; never label it a safe retry
                # just because a response exists. 4xx is a confirmed rejection.
                if 400 <= stream.status < 500 and stream.status not in {408, 409}:
                    return result("failed", "provider_http_" + str(stream.status),
                                  retryable=stream.status == 429)
                return result("unknown", "provider_http_" + str(stream.status))
            if str(headers.get("content-encoding", "identity")).strip().lower() not in ("", "identity"):
                # This transport explicitly requests identity. Never decode a
                # compressed/mislabeled body as text or silently discard bytes.
                raise ProtocolFailure("response_content_encoding_unsupported")
            content_type = str(headers.get("content-type", "")).lower()
            if "application/json" in content_type and not any("text/event-stream" in value.lower() for value in http_content_type_values):
                wire_response_format = "json"
                try:
                    final = json.loads(stream.read(16 * 1024 * 1024))
                except (ValueError, UnicodeError):
                    raise ProtocolFailure("response_invalid_json") from None
                if not isinstance(final, dict):
                    raise ProtocolFailure("response_invalid_json")
                kind = {"completed": "response.completed", "incomplete": "response.incomplete", "failed": "response.failed"}.get(final.get("status"))
                if not kind:
                    raise ProtocolFailure("response_terminal_status_missing")
                evidence.consume({"type": kind, "response": final})
            else:
                # We explicitly requested stream=True. Like the installed SDK,
                # decode that protocol directly even if a route omits or changes
                # Content-Type. This is not acceptance of arbitrary bodies: the
                # strict SSE decoder and final-response validation still apply.
                wire_response_format = "sse"
                for event in _sse_events(stream.iter_lines()):
                    evidence.consume(event)
                    if evidence.final is not None:
                        break
            final = evidence.final
            if final is None:
                return result("unknown", "stream_final_response_missing")
            if not _returned_model_matches(evidence.returned_model, self.profile.wire_model):
                return result("failed", "provider_model_mismatch")
            final_status = final.get("status")
            if final_status == "failed" or final.get("_event_type") == "error":
                error = final.get("error") or {}
                code = _identifier(error.get("code") if isinstance(error, dict) else None)
                return result("failed", code, retryable=code in {"server_error", "rate_limit_exceeded", "overloaded"})
            if final_status == "incomplete":
                reason = final.get("incomplete_details") or {}
                return result("incomplete", _identifier(reason.get("reason") if isinstance(reason, dict) else None, "response_incomplete"))
            if final_status != "completed" or final.get("_event_type") != "response.completed":
                return result("unknown", "response_terminal_status_mismatch")
            final_items = final.get("output")
            if final_items is None:
                if sorted(evidence.items) != list(range(len(evidence.items))):
                    return result("unknown", "stream_output_items_missing")
                final_items = [evidence.items[k] for k in sorted(evidence.items)]
            if not isinstance(final_items, list) or any(not isinstance(x, dict) for x in final_items):
                return result("failed", "response_output_invalid")
            text, refusal, unexpected = _output_text(final_items)
            if refusal or evidence.refusal:
                return result("failed", "model_refusal", text=text)
            if unexpected:
                return result("failed", "unexpected_output_or_tool_call", text=text)
            if not text.strip():
                return result("failed", "model_output_empty", text=text)
            return result("completed", "stop", text=text)
        except DispatchDenied as exc:
            if type(self.transport) is HTTPSOneShotTransport and getattr(exc,'transport_owner',None) is self.transport:
                transport_info = exc.diagnostics or {}
            return result("not_sent", exc.code, retryable=exc.retryable)
        except TransportFailure as exc:
            trusted = (type(self.transport) is HTTPSOneShotTransport
                and exc.transport_owner is self.transport)
            if trusted:
                transport_info = exc.diagnostics or {}
            elif type(self.transport) is HTTPSOneShotTransport and type(stream) is _HTTPStream:
                transport_info = exc.diagnostics or transport_info
            # A committed dispatch intent is not itself an HTTP byte. Only the
            # exact one-shot transport instance may prove no request started,
            # and only before any stream/header/event was returned. An injected
            # transport or a later stream error cannot downgrade uncertainty.
            no_http_proven = (trusted and exc.dispatched is False
                and transport_info.get('http_send_started') is False
                and transport_info.get('phase') in ('tls_connect', 'dispatch_guard')
                and stream is None and status_code is None and evidence.events == 0)
            dispatched = False if no_http_proven else dispatched or exc.dispatched
            return result("unknown" if dispatched else "not_sent", exc.code, retryable=not dispatched)
        except ProtocolFailure as exc:
            return result("unknown" if dispatched else "not_sent", str(exc))
        except (CredentialError, ValueError) as exc:
            # All these exceptions are generated locally using stable codes.
            return result("unknown" if dispatched else "not_sent", _identifier(str(exc), "model_preflight_failed"))
        except Exception:
            return result("unknown" if dispatched else "not_sent", "model_unexpected_error")
        finally:
            if stream is not None:
                try:
                    stream.close()
                except Exception:
                    pass
