"""Bounded private diagnostics for the closed gate; never a wire payload.

Every exported label is fixed. Exception messages, arbitrary class names,
tracebacks, paths, request contents and provider replies are deliberately absent.
Production callers omit the recorder and retain the same protocol and policy.
"""
from __future__ import annotations

from contextlib import contextmanager
from threading import Lock


PROTOCOL_FAILURE_CODES = frozenset("""
untrusted_peer untrusted_socket workspace_not_ready invalid_listener
socket_activation_required worker_socket_activation_required worker_socket_invalid
worker_stop_unconfirmed worker_already_serving invalid_frame frame_too_large
invalid_json duplicate_field invalid_request invalid_identifier invalid_number
invalid_text text_too_large empty_text invalid_identity unsupported_protocol
unknown_operation unknown_worker_operation invalid_gateway_reply gateway_unavailable
invalid_worker_admission invalid_worker_request invalid_worker_reply
invalid_worker_attempt invalid_worker_session invalid_worker_outcome
invalid_worker_history invalid_worker_question invalid_server_identity_map
unapproved_identity unsafe_configuration configuration_changed unsafe_worker_directory
unsafe_worker_initialization unsafe_worker_receipts worker_receipts_not_initialized
worker_receipts_schema_mismatch readiness_admission_not_closed
readiness_caller_cgroup_mismatch readiness_caller_identity_mismatch readiness_failed
readiness_gateway_reply_invalid readiness_gateway_unavailable readiness_generation_invalid
readiness_generation_mismatch readiness_invocation_missing readiness_nonce_invalid
readiness_policy_changed readiness_policy_not_closed readiness_receipt_changed
readiness_receipt_parent_untrusted readiness_receipt_too_large readiness_receipt_untrusted
readiness_receipt_write_failed readiness_role_invalid readiness_runtime_invalid
readiness_source_untrusted readiness_working_directory_mismatch
stream_eof stream_incomplete stream_timeout connection_reset connection_refused
connection_aborted broken_pipe file_missing file_permission_denied
filesystem_operation_failed command_timeout invalid_text_encoding type_error
invalid_value required_field_missing unexpected_error sqlite_error
diagnostic_label_invalid
""".split())

PROTOCOL_STAGES = frozenset("""
frontend_challenge frontend_connect frontend_send frontend_receive
frontend_reply_envelope frontend_reply_fields frontend_reply_identity frontend_generation
client_closed_expectation client_negative_peer client_negative_peer_connect
client_negative_peer_send client_negative_peer_receive client_negative_peer_expectation
client_malformed_nonce client_extra_actor client_malformed_connect client_malformed_send
client_malformed_receive client_malformed_expectation
client_malformed_nonce_connect client_malformed_nonce_send client_malformed_nonce_receive
client_malformed_nonce_expectation client_extra_actor_connect client_extra_actor_send
client_extra_actor_receive client_extra_actor_expectation
gateway_peer_check gateway_receive gateway_dispatch gateway_send gateway_request_validate
gateway_local_admission gateway_worker_admission gateway_closed_pair gateway_policy_recheck
worker_peer_check worker_receive worker_admission worker_send worker_connect worker_request_validate
worker_request_send worker_reply_receive worker_reply_validate
peer_credentials peer_uid peer_pidfd peer_cgroup_first peer_process_owner
peer_cgroup_second peer_cgroup_match peer_process_alive socket_path socket_inode
socket_ancestry socket_server_credentials wire_socket_connect
admission_policy_read admission_policy_validate admission_estop_check admission_worker_probe
""".split())

_EXCEPTION_TYPES = frozenset("""
Exception GatewayError StaleAttempt ReadinessRefusal GateRefusal
OSError FileNotFoundError PermissionError IsADirectoryError NotADirectoryError
EOFError IncompleteReadError TimeoutError ConnectionResetError ConnectionRefusedError
ConnectionAbortedError BrokenPipeError InterruptedError TimeoutExpired JSONDecodeError
UnicodeDecodeError UnicodeEncodeError TypeError ValueError KeyError IndexError
AttributeError RuntimeError AssertionError RecursionError NotImplementedError
DatabaseError OperationalError IntegrityError ProgrammingError InterfaceError
NotSupportedError DataError InternalError
""".split())
_EXCEPTION_MODULES = frozenset({
    "builtins", "asyncio.exceptions", "subprocess", "json.decoder", "sqlite3",
    "workspace_gateway.errors", "workspace_gateway.readiness", "gate.service_gate_contract",
})
MAX_CAUSES = 4
MAX_EVENTS = 128


def protocol_failure_value(value):
    return value if type(value) is str and value in PROTOCOL_FAILURE_CODES else None


def protocol_failure_code(exc):
    value = protocol_failure_value(exc.args[0]) if len(exc.args) == 1 else None
    if value is not None:
        return value
    kind = type(exc)
    if kind.__module__ == "asyncio.exceptions" and kind.__name__ == "IncompleteReadError":
        return "stream_incomplete"
    # Specific connection errors must precede OSError; TimeoutError is OSError too.
    for error_class, code in ((TimeoutError, "stream_timeout"), (EOFError, "stream_eof"),
                       (ConnectionResetError, "connection_reset"),
                       (ConnectionRefusedError, "connection_refused"),
                       (ConnectionAbortedError, "connection_aborted"),
                       (BrokenPipeError, "broken_pipe"),
                       (FileNotFoundError, "file_missing"),
                       (PermissionError, "file_permission_denied"),
                       (OSError, "filesystem_operation_failed")):
        if isinstance(exc, error_class):
            return code
    if kind.__module__ == "sqlite3":
        return "sqlite_error"
    return {"TimeoutExpired": "command_timeout", "JSONDecodeError": "invalid_json",
            "UnicodeDecodeError": "invalid_text_encoding", "UnicodeEncodeError": "invalid_text_encoding",
            "TypeError": "type_error", "ValueError": "invalid_value",
            "KeyError": "required_field_missing"}.get(kind.__name__, "unexpected_error")


def _exception_type(exc):
    kind = type(exc)
    return (kind.__name__ if kind.__module__ in _EXCEPTION_MODULES
            and kind.__name__ in _EXCEPTION_TYPES else "Exception")


def _cause(exc):
    if exc.__cause__ is not None:
        return exc.__cause__
    return None if exc.__suppress_context__ else exc.__context__


def failure_details(exc, *, code_for=protocol_failure_code):
    """Flat bounded cause chain; values are labels or bounded numeric errno only."""
    def one(error):
        row = {"code": code_for(error), "exception_type": _exception_type(error)}
        for attribute, key, upper in (("errno", "errno", 4095),
                                      ("sqlite_errorcode", "sqlite_code", 65535)):
            value = getattr(error, attribute, None)
            if type(value) is int and 0 <= value <= upper:
                row[key] = value
        return row

    result = one(exc)
    visited, causes = {id(exc)}, []
    selected = _cause(exc)
    while isinstance(selected, BaseException) and id(selected) not in visited and len(causes) < MAX_CAUSES:
        visited.add(id(selected))
        causes.append(one(selected))
        selected = _cause(selected)
    if causes:
        result["causes"] = causes
    if selected is not None:
        result["causes_truncated"] = True
    return result


def sanitize_failure_details(value, *, code_value=protocol_failure_value):
    """Project child-provided data onto the same finite diagnostic contract."""
    def one(row):
        if type(row) is not dict:
            return None
        code = code_value(row.get("code"))
        kind = row.get("exception_type")
        if code is None or type(kind) is not str or kind not in _EXCEPTION_TYPES:
            return None
        cleaned = {"code": code, "exception_type": kind}
        for key, upper in (("errno", 4095), ("sqlite_code", 65535)):
            candidate = row.get(key)
            if type(candidate) is int and 0 <= candidate <= upper:
                cleaned[key] = candidate
        return cleaned

    result = one(value)
    if result is None:
        return None
    causes = value.get("causes")
    if type(causes) is list:
        result["causes"] = [cleaned for row in causes[:MAX_CAUSES]
                            if (cleaned := one(row)) is not None]
        if len(causes) > MAX_CAUSES:
            result["causes_truncated"] = True
    if value.get("causes_truncated") is True:
        result["causes_truncated"] = True
    return result


def sanitize_diagnostic_snapshot(value, *, failure_sanitizer=sanitize_failure_details):
    if type(value) is not dict or type(value.get("schema")) is not int or value["schema"] != 1:
        return None
    rows, dropped = value.get("events"), value.get("dropped_events")
    if type(rows) is not list or type(dropped) is not int or not 0 <= dropped <= 2**31 - 1:
        return None
    events = []
    omitted = 0
    for row in rows[:MAX_EVENTS]:
        if (type(row) is not dict or type(row.get("stage")) is not str
                or row["stage"] not in PROTOCOL_STAGES or row.get("status") not in ("passed", "failed")):
            omitted += 1
            continue
        cleaned = {"stage": row["stage"], "status": row["status"]}
        if row["status"] == "failed":
            details = failure_sanitizer(row.get("error"))
            if details is None:
                omitted += 1
                continue
            cleaned["error"] = details
        events.append(cleaned)
    omitted += max(0, len(rows) - MAX_EVENTS)
    return {"schema": 1, "events": events,
            "dropped_events": min(2**31 - 1, dropped + omitted)}


class DiagnosticRecorder:
    """Per-process, thread-safe and bounded. No request/body values are accepted."""
    def __init__(self, *, failure_details=failure_details, limit=MAX_EVENTS):
        if type(limit) is not int or not 1 <= limit <= MAX_EVENTS:
            raise ValueError("diagnostic_label_invalid")
        self._details = failure_details
        self._limit = limit
        self._lock = Lock()
        self._events = []
        self._failures = []
        self._dropped = 0

    def record(self, stage, exc=None):
        if type(stage) is not str or stage not in PROTOCOL_STAGES:
            raise ValueError("diagnostic_label_invalid")
        row = {"stage": stage, "status": "passed" if exc is None else "failed"}
        if exc is not None:
            row["error"] = self._details(exc)
        with self._lock:
            if len(self._events) < self._limit:
                self._events.append(row)
            else:
                self._dropped = min(2**31 - 1, self._dropped + 1)
            # Keep bounded references to distinguish exception identities safely;
            # none of these objects, messages or tracebacks are serialized.
            if exc is not None and not any(error is exc for error, _ in self._failures):
                if len(self._failures) == self._limit:
                    self._failures.pop(0)
                self._failures.append((exc, stage))

    def failure_stage(self, exc):
        chain, visited = [], set()
        current = exc
        while isinstance(current, BaseException) and id(current) not in visited and len(chain) <= MAX_CAUSES:
            visited.add(id(current))
            chain.append(current)
            current = _cause(current)
        with self._lock:
            for error in reversed(chain):
                for observed, stage in self._failures:
                    if observed is error:
                        return stage
        return None

    def snapshot(self):
        # Every event was constructed here; copy bounded dict/list values so a
        # caller cannot mutate the recorder while service threads are running.
        from copy import deepcopy
        with self._lock:
            return {"schema": 1, "events": deepcopy(self._events), "dropped_events": self._dropped}


@contextmanager
def diagnostic_step(recorder, stage):
    try:
        yield
    except Exception as exc:
        if recorder is not None:
            recorder.record(stage, exc)
        raise
    else:
        if recorder is not None:
            recorder.record(stage)
