"""Strict JSON decoding with two lossless, audited envelope repairs.

No general JSON guessing, truncation recovery, new facts or model calls. A repair
is eligible only when the whole resulting object has the current two-field
response shape. Semantic validation and source coverage remain broker duties.
"""
from __future__ import annotations
import hashlib
import json

POLICY = 'strict-json-envelope-v1'


class DescriptionJSONError(ValueError):
    pass


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False)


def sha(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise DescriptionJSONError('duplicate_json_key')
        result[key] = value
    return result


def _constant(value):
    raise DescriptionJSONError('nonfinite_json')


def strict_loads(raw):
    if not isinstance(raw, str):
        raise DescriptionJSONError('invalid_json_input')
    return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)


def _shape(value):
    return (isinstance(value, dict) and set(value) == {'description', 'uncertainties'}
            and isinstance(value['description'], str)
            and bool(value['description'].strip()) and '\0' not in value['description']
            and isinstance(value['uncertainties'], list)
            and all(isinstance(x, str) and bool(x.strip()) and '\0' not in x
                    for x in value['uncertainties']))


def _whitespace_controls(raw):
    inside = escaped = False
    edits = []
    output = []
    escapes = {'\n': '\\n', '\r': '\\r', '\t': '\\t'}
    for index, char in enumerate(raw):
        if inside and not escaped and ord(char) < 32:
            if char not in escapes:
                return None
            replacement = escapes[char]
            edits.append({'offset': index, 'before': char, 'after': replacement})
            output.append(replacement)
            continue
        output.append(char)
        if escaped:
            escaped = False
        elif inside and char == '\\':
            escaped = True
        elif char == '"':
            inside = not inside
    if not edits or inside or escaped:
        return None
    candidate = ''.join(output)
    # strict=False relaxes only literal controls in string values. This equality
    # proves escaping did not alter their decoded codepoints or any other value.
    original = json.loads(raw, strict=False, object_pairs_hook=_pairs,
                          parse_constant=_constant)
    result = strict_loads(candidate)
    if result != original:
        return None
    return candidate, result, edits


def _stray_description_bracket(raw, error):
    if error.msg != "Expecting ',' delimiter" or raw[error.pos:error.pos+1] != ']':
        return None
    decoder = json.JSONDecoder(object_pairs_hook=_pairs, parse_constant=_constant)
    def space(index):
        while index < len(raw) and raw[index] in ' \t\r\n':
            index += 1
        return index
    index = space(0)
    if raw[index:index+1] != '{':
        return None
    key, index = decoder.raw_decode(raw, space(index+1))
    if key != 'description':
        return None
    index = space(index)
    if raw[index:index+1] != ':':
        return None
    description, index = decoder.raw_decode(raw, space(index+1))
    if not isinstance(description, str) or space(index) != error.pos:
        return None
    if raw[space(error.pos+1):space(error.pos+1)+1] != ',':
        return None
    candidate = raw[:error.pos] + raw[error.pos+1:]
    result = strict_loads(candidate)
    if not _shape(result) or result['description'] != description:
        return None
    return candidate, result, [{'offset': error.pos, 'before': ']', 'after': ''}]


def decode(raw, *, allow_repair=False):
    """Return (value, proof-or-None); malformed/ambiguous envelopes stay errors."""
    try:
        return strict_loads(raw), None
    except json.JSONDecodeError as original_error:
        if not allow_repair:
            raise DescriptionJSONError('invalid_model_json') from None
        candidates = []
        for kind, callback in (
            ('escape_string_whitespace', lambda: _whitespace_controls(raw)),
            ('remove_stray_description_bracket', lambda: _stray_description_bracket(raw, original_error)),
        ):
            try:
                item = callback()
                if item is not None and _shape(item[1]):
                    candidates.append((kind, *item))
            except (ValueError, TypeError, IndexError, UnicodeError):
                pass
        if len(candidates) != 1:
            raise DescriptionJSONError('json_envelope_not_unambiguous') from None
        kind, candidate, result, edits = candidates[0]
        proof = {'policy': POLICY, 'kind': kind, 'raw_sha256': sha(raw),
                 'repaired_json_sha256': sha(candidate),
                 'semantic_sha256': sha(canonical(result)), 'edits': edits}
        return result, proof


def verify(raw, result, proof):
    """Proof carries only punctuation/whitespace edits and hashes, never prose."""
    if not isinstance(proof, dict):
        raise DescriptionJSONError('json_repair_proof_invalid')
    decoded, expected = decode(raw, allow_repair=True)
    if expected is None or proof != expected or canonical(decoded) != canonical(result):
        raise DescriptionJSONError('json_repair_proof_mismatch')
    return expected
