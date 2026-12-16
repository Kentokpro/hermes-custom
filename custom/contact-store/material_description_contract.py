"""Validation contract for attachment descriptions; no model calls or writes.

This module is preparation for the dedicated description queue. It is not an
installed worker and must not be used to mark the legacy extraction queue ready.
Full speech transcripts are deliberately outside this contract.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import re

PIPELINE = 'attachment-description-v2'
COMPLETION_POLICY = 'recognized-content-v1'
MODEL = 'gpt-6.1-terra'
REASONING = 'medium'
REQUESTED_DESCRIPTION_CHARS = 6000
MAX_DESCRIPTION_CHARS = 8000
# Previously committed answers remain readable; never use this for new results.
MAX_RECORDED_DESCRIPTION_CHARS = 8192
MAX_MERGE_CHARS = 24000
MAX_MERGE_PARTS = 8
AUDIO_KINDS = frozenset(('voice', 'audio', 'video', 'video_note'))
HEX = re.compile(r'[0-9a-f]{64}\Z')


class ContractError(ValueError):
    pass


@dataclass(frozen=True)
class Source:
    owner: int
    peer: int
    message_id: int
    version: int
    digest: str
    kind: str

    def __post_init__(self):
        for field in ('owner', 'message_id', 'version'):
            if type(getattr(self, field)) is not int or getattr(self, field) <= 0:
                raise ContractError('invalid_identity')
        if type(self.peer) is not int or not -(2**63) < self.peer < 2**63 or self.peer == 0:
            raise ContractError('invalid_identity')
        if not isinstance(self.digest, str) or not HEX.fullmatch(self.digest):
            raise ContractError('invalid_source_hash')
        if self.kind not in ('photo', 'document'):
            raise ContractError('source_not_a_retained_attachment')

    def key(self):
        return (self.owner, self.peer, self.message_id, self.version, self.digest,
                PIPELINE, MODEL, REASONING)


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False)


def request_identity(source: Source, part_index: int, cursor, evidence_hash: str,
                     stage='describe'):
    """Stable job/request identity, including the pinned model and actual input.

    Different source versions, extraction cursors, model versions or evidence
    must not accidentally reuse a paid result. No private body is returned.
    """
    if type(part_index) is not int or part_index < 0:
        raise ContractError('invalid_part_index')
    if stage not in ('describe', 'reduce'):
        raise ContractError('invalid_stage')
    if not isinstance(evidence_hash, str) or not HEX.fullmatch(evidence_hash):
        raise ContractError('invalid_evidence_hash')
    return sha256(canonical([source.key(), stage, part_index, cursor,
                             evidence_hash]).encode('utf-8')).hexdigest()


def validate_route(actual_model, actual_reasoning, actual_provider, expected_provider):
    """Aliases must already have been normalized by the verified adapter."""
    if actual_model != MODEL or actual_reasoning != REASONING:
        raise ContractError('description_route_changed')
    if not expected_provider or actual_provider != expected_provider:
        raise ContractError('description_provider_changed')


def validate_output_shape(value):
    """Current model contract; server-owned completeness is never model output."""
    if not isinstance(value,dict) or set(value)!={'description','uncertainties'}:
        raise ContractError('invalid_description_schema')
    text=value['description']
    if not isinstance(text,str) or not text.strip() or chr(0) in text:
        raise ContractError('empty_or_invalid_description')
    uncertain=value['uncertainties']
    if not isinstance(uncertain,list) or any(not isinstance(x,str) or not x.strip() or chr(0) in x for x in uncertain):
        raise ContractError('invalid_uncertainty')
    return value


def validate_result(value, *, locators, extraction_done, pending_visual,
                    incomplete, allow_metadata_only=False, _already_recorded=False,
                    strict_contract=False):
    """Server certifies delivery/processing, never perfect model recognition.

    New replies contain only description and uncertainties. Optional old model
    fields remain accepted during upgrades, but cannot define technical source
    coverage. A model's unreadable pixels are limitations, not parser failures.
    _already_recorded is used only when comparing a DB-committed immutable
    result during receipt acknowledgement, never to accept a new model reply.
    """
    if strict_contract and not _already_recorded:validate_output_shape(value)
    allowed={'description','uncertainties','complete','coverage','scope'}
    if not isinstance(value,dict) or 'description' not in value or set(value)-allowed:
        raise ContractError('invalid_description_schema')
    if 'complete' in value and type(value['complete']) is not bool:
        raise ContractError('invalid_completeness')
    if 'scope' in value and value['scope'] not in ('content','verified_metadata'):
        raise ContractError('invalid_description_scope')
    if value.get('scope')=='verified_metadata' and not allow_metadata_only:
        raise ContractError('metadata_does_not_replace_content')
    text=value['description']
    if not isinstance(text,str) or not text.strip() or '\0' in text:
        raise ContractError('empty_or_invalid_description')
    maximum=MAX_RECORDED_DESCRIPTION_CHARS if _already_recorded else MAX_DESCRIPTION_CHARS
    if len(text)>maximum:raise ContractError('description_too_long')
    missing_uncertainties='uncertainties' not in value
    uncertainties=value.get('uncertainties',['Ограничения распознавания в сохранённом ответе модели не указаны.'])
    if not isinstance(uncertainties,list) or any(not isinstance(x,str) or not x.strip() or '\0' in x for x in uncertainties):
        raise ContractError('invalid_uncertainty')
    if not isinstance(locators,(list,tuple)) or not locators or any(not isinstance(x,str) or not x for x in locators) or len(set(locators))!=len(locators):
        raise ContractError('invalid_server_coverage')
    if 'coverage' in value and (not isinstance(value['coverage'],list) or any(not isinstance(x,str) for x in value['coverage'])):
        raise ContractError('invalid_description_lists')
    evidence_complete=extraction_done is True and pending_visual==0 and incomplete is False
    limited=bool(uncertainties) or value.get('complete') is False
    result=dict(description=text.strip(),uncertainties=uncertainties,
        coverage=list(locators),coverage_basis='server_provided_fragments',
        scope='verified_metadata' if allow_metadata_only else 'content',
        complete=evidence_complete,source_complete=evidence_complete,
        completion_policy=COMPLETION_POLICY,
        processing_status=('completed_with_limitations' if limited else 'completed') if evidence_complete else 'technical_incomplete')
    legacy={k:value[k] for k in ('complete','coverage','scope') if k in value}
    if legacy:result['legacy_model_claims']=legacy
    if missing_uncertainties:result['response_normalization']=['missing_uncertainties']
    return result


def merge_evidence(nodes, start, *, max_parts=MAX_MERGE_PARTS):
    """Deterministic bounded fan-in. A level needs O(n) calls and never one giant prompt.

    ``nodes`` are already committed outputs of one lower level, not caller text.
    A node locator addresses the persisted coverage tree. Leaf locators remain in
    leaf rows; repeating every source locator in every reduction would grow without bound.
    """
    if type(max_parts) is not int or not 1 <= max_parts <= 64:
        raise ContractError('invalid_merge_part_limit')
    if type(start) is not int or not 0 <= start < len(nodes):
        raise ContractError('invalid_merge_cursor')
    selected=[]
    chars=0
    for node in nodes[start:]:
        if not isinstance(node,dict) or set(node) not in ({'locator','text'}, {'locator','text','uncertainties'}):
            raise ContractError('invalid_merge_node')
        if not isinstance(node['text'],str) or not node['text'].strip() or len(node['text']) > MAX_RECORDED_DESCRIPTION_CHARS:
            raise ContractError('invalid_merge_node')
        if 'uncertainties' in node and (not isinstance(node['uncertainties'],list) or any(not isinstance(x,str) for x in node['uncertainties'])):
            raise ContractError('invalid_merge_node')
        size=len(canonical(node))
        if selected and (chars+size > MAX_MERGE_CHARS or len(selected) >= max_parts):
            break
        selected.append(node)
        chars+=size
    if len(nodes)>1 and start==0 and len(selected)<2:
        raise ContractError('merge_cannot_reduce')
    end=start+len(selected)
    return {'parts':selected,'coverage':[n['locator'] for n in selected],
            'next_cursor':end,'done':end==len(nodes),'source_complete':True,
            'allow_metadata_only':False,'stage':'merge'}


def same_recorded_result(stored,normalized,raw,*,locators,source_complete):
    """An old ACK may arrive after upgrade; do not rewrite its proved result."""
    if canonical(stored)==canonical(normalized):return True
    fields={'description','complete','coverage','uncertainties','scope'}
    if not isinstance(stored,dict) or 'completion_policy' in stored or not isinstance(raw,dict) or set(raw)!=fields:
        return False
    coverage=raw.get('coverage')
    if not isinstance(coverage,list) or not coverage or any(x not in locators for x in coverage) or len(set(coverage))!=len(coverage):return False
    legacy=dict(raw,description=raw['description'].strip(),
        complete=raw['complete'] and source_complete and set(coverage)==set(locators),
        source_complete=source_complete)
    return canonical(stored)==canonical(legacy)


def can_publish(*, source_matches, permission_current, original_verified,
                pages_expected, pages_done, unresolved_calls, result):
    """Publication does not infer success from an empty job queue."""
    return (source_matches is True and permission_current is True
            and original_verified is True and type(pages_expected) is int
            and pages_expected > 0 and type(pages_done) is int
            and pages_done == pages_expected and unresolved_calls == 0
            and isinstance(result, dict) and result.get('complete') is True
            and result.get('source_complete') is True)
