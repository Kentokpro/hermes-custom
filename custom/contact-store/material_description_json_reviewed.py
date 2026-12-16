"""Lossless envelope corrections for individually hash-reviewed old receipts.

This module is not used by the ordinary model-response decoder. Callers must
first verify the immutable receipt and supply its separately reviewed raw hash
and one exact correction kind. No source text or model request is generated.
"""
from __future__ import annotations

import json

from material_description_json import (
    DescriptionJSONError, POLICY, _pairs, _constant, _shape, canonical, sha,
    strict_loads,
)

KINDS = frozenset({
    'reviewed_insert_field_comma',
    'reviewed_remove_early_object_close',
    'reviewed_remove_blank_key_without_value',
    'reviewed_replace_terminal_u0625',
    'reviewed_remove_terminal_equals',
    'reviewed_add_final_object_close',
    'reviewed_remove_format_prefix',
})


FORMAT_ONLY_PREFIX = "Сосредоточиться на итоговом JSON. (Note: actually output only JSON)\n"
DAY_KINDS = frozenset({
    'reviewed_remove_terminal_equals',
    'reviewed_add_final_object_close',
    'reviewed_remove_format_prefix',
})


def _decode_day_envelope(raw, expected_kind):
    """Only exact reviewed envelope edits; never infer a missing value."""
    trimmed = raw.rstrip(' \t\r\n')
    if expected_kind == 'reviewed_remove_terminal_equals':
        if not trimmed.endswith('='):
            raise ValueError()
        index = len(trimmed) - 1
        edit = dict(offset=index, before='=', after='')
    elif expected_kind == 'reviewed_add_final_object_close':
        if not trimmed.endswith(']'):
            raise ValueError()
        edit = dict(offset=len(trimmed), before='', after='}')
    elif expected_kind == 'reviewed_remove_format_prefix':
        if not raw.startswith(FORMAT_ONLY_PREFIX):
            raise ValueError()
        edit = dict(offset=0, before=FORMAT_ONLY_PREFIX, after='')
    else:
        raise ValueError()
    start = edit['offset']; stop = start + len(edit['before'])
    candidate = raw[:start] + edit['after'] + raw[stop:]
    result = strict_loads(candidate)
    if not _shape(result):
        raise ValueError()
    return result, dict(policy=POLICY, kind=expected_kind, raw_sha256=sha(raw),
                       repaired_json_sha256=sha(candidate),
                       semantic_sha256=sha(canonical(result)), edits=[edit])


def decode_reviewed(raw, *, expected_raw_sha256, expected_kind):
    """Preserve both independently parsed values; correct only their envelope."""
    if (not isinstance(raw, str) or not isinstance(expected_kind, str) or expected_kind not in KINDS
            or not isinstance(expected_raw_sha256, str)
            ):
        raise DescriptionJSONError('reviewed_json_not_authorized')
    try:
        if sha(raw) != expected_raw_sha256:
            raise ValueError()
    except (ValueError, UnicodeError):
        raise DescriptionJSONError('reviewed_json_not_authorized') from None
    if expected_kind in DAY_KINDS:
        try:
            return _decode_day_envelope(raw, expected_kind)
        except (ValueError, TypeError, IndexError, UnicodeError):
            raise DescriptionJSONError('reviewed_json_envelope_mismatch') from None
    decoder = json.JSONDecoder(object_pairs_hook=_pairs, parse_constant=_constant)

    def space(index):
        while index < len(raw) and raw[index] in ' \t\r\n':
            index += 1
        return index

    def char(index):
        return raw[index:index + 1]

    def field(index, key):
        found, end = decoder.raw_decode(raw, space(index))
        if found != key:
            raise DescriptionJSONError('reviewed_json_field_mismatch')
        end = space(end)
        if char(end) != ':':
            raise DescriptionJSONError('reviewed_json_field_mismatch')
        start = space(end + 1)
        value, end = decoder.raw_decode(raw, start)
        return value, end, (start, end)

    try:
        index = space(0)
        if char(index) != '{':
            raise ValueError()
        description, end, description_span = field(index + 1, 'description')
        index = space(end)
        edits = []
        observed = None
        if char(index) == ',':
            index += 1
        elif char(index) == '"':
            observed = 'reviewed_insert_field_comma'
            edits = [{'offset': index, 'before': '', 'after': ','}]
        elif char(index) == '}':
            comma = space(index + 1)
            if char(comma) != ',':
                raise ValueError()
            observed = 'reviewed_remove_early_object_close'
            edits = [{'offset': index, 'before': '}', 'after': ''}]
            index = comma + 1
        else:
            raise ValueError()
        uncertainties, end, uncertainties_span = field(index, 'uncertainties')
        tail = space(end)
        if observed is not None:
            if char(tail) != '}' or space(tail + 1) != len(raw):
                raise ValueError()
        elif char(tail) == ',':
            key, key_end = decoder.raw_decode(raw, space(tail + 1))
            closing = space(key_end)
            # The reviewed receipt has precisely one ASCII space, no colon or
            # value. Never discard an unknown field, empty string, or prose.
            if key != ' ' or char(closing) != '}' or space(closing + 1) != len(raw):
                raise ValueError()
            observed = 'reviewed_remove_blank_key_without_value'
            edits = [{'offset': tail, 'before': raw[tail:key_end], 'after': ''}]
        elif char(tail) == '\u0625' and space(tail + 1) == len(raw):
            observed = 'reviewed_replace_terminal_u0625'
            edits = [{'offset': tail, 'before': '\u0625', 'after': '}'}]
        else:
            raise ValueError()
        if observed != expected_kind:
            raise ValueError()
        original_values = {'description': description, 'uncertainties': uncertainties}
        if not _shape(original_values):
            raise ValueError()
        # Prove the selected edit does not touch either original value's
        # lexical representation, including escapes and uncertainty strings.
        for edit in edits:
            start, stop = edit['offset'], edit['offset'] + len(edit['before'])
            for left, right in (description_span, uncertainties_span):
                if (start < right and stop > left) or (start == stop and left < start < right):
                    raise ValueError()
        candidate = raw
        for edit in reversed(edits):
            start = edit['offset']; stop = start + len(edit['before'])
            if candidate[start:stop] != edit['before']:
                raise ValueError()
            candidate = candidate[:start] + edit['after'] + candidate[stop:]
        result = strict_loads(candidate)
        if result != original_values or not _shape(result):
            raise ValueError()
        proof = {'policy': POLICY, 'kind': observed, 'raw_sha256': sha(raw),
                 'repaired_json_sha256': sha(candidate),
                 'semantic_sha256': sha(canonical(result)), 'edits': edits}
        return result, proof
    except (ValueError, TypeError, IndexError, UnicodeError):
        raise DescriptionJSONError('reviewed_json_envelope_mismatch') from None
