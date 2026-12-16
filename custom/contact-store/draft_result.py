"""Separate recipient text from the Hermes CLI's diagnostic event stream."""
import json
import re


class DraftOutputError(ValueError):
    """Only safe error codes, never a prompt, response, or provider payload."""


# This is ONLY for the known, leading CLI notice in already saved drafts.
# New generations use the typed result envelope and are never cleaned by regex.
_LEGACY_NOTICE = re.compile(
    r'\A⚠\ufe0f?[ \t]+Модель «[^»\r\n]{1,200}» нормализована в '
    r'«[^»\r\n]{1,200}» для [a-zA-Z0-9_-]{1,80}\.[ \t]*\r?\n'
)


def remove_legacy_notice(text):
    if not isinstance(text, str):
        raise DraftOutputError('invalid_draft_body')
    return _LEGACY_NOTICE.sub('', text, count=1)


def recipient_text(text, max_chars=3000):
    if not isinstance(text, str) or not text.strip():
        raise DraftOutputError('empty_final_response')
    text = text.strip()
    if len(text) > max_chars:
        raise DraftOutputError('final_response_too_long')
    if remove_legacy_notice(text) != text:
        raise DraftOutputError('technical_notice_in_final_response')
    return text


def final_response(stdout):
    """Accept one successful terminal result, never diagnostics or text deltas.

    Startup notices may precede the JSONL protocol in this Hermes version.
    Non-JSON lines cannot become recipient text. A malformed protocol record,
    failed run, duplicate terminal record, or incomplete run fails closed.
    """
    if not isinstance(stdout, str) or len(stdout.encode('utf-8')) > 8 * 1024**2:
        raise DraftOutputError('invalid_result_stream')
    initialized = False
    result = None
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            if initialized and line.startswith(('{', '[')):
                raise DraftOutputError('malformed_result_stream') from None
            continue
        if not isinstance(event, dict):
            raise DraftOutputError('invalid_result_record')
        kind = event.get('type')
        if result is not None:
            raise DraftOutputError('record_after_terminal_result')
        if kind == 'system' and event.get('subtype') == 'init':
            if initialized:
                raise DraftOutputError('duplicate_result_init')
            initialized = True
        elif not initialized:
            raise DraftOutputError('result_init_missing')
        elif kind == 'result':
            code = event.get('exit_code')
            if type(code) is not int or code != 0 or event.get('error'):
                raise DraftOutputError('model_result_unsuccessful')
            result = recipient_text(event.get('text'))
        elif kind not in ('text', 'tool_use', 'tool_result'):
            raise DraftOutputError('unknown_result_record')
    if result is None:
        raise DraftOutputError('terminal_result_missing')
    return result
