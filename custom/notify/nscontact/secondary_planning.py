"""Plan whole memory prefixes including the space required for their result.

The catalogue's context ceiling is observed; output_reserve is an application
reserve, NOT an asserted provider output-token maximum. An allowed Unicode
output character takes at most four UTF-8 bytes, hence at most four byte-BPE
tokens. The existing output reserve remains additional headroom for reasoning
and unmodelled output. This deliberately conservative bound avoids relying on
an input/output token ratio for a future text that does not exist yet.
"""
from __future__ import annotations

from dataclasses import asdict

from .compression_config import secondary_bounds, secondary_instructions
from .core import ContextError
from .model import count_input_tokens
from .prompts import SECONDARY

CAPACITY_REASONS = (
    'fresh_context_at_secondary_threshold',
    'memory_unit_exceeds_secondary_output_budget',
    'memory_unit_exceeds_model_window',
)


def limit_identity(limits):
    """Refresh time must not turn the same capacity finding into a new event."""
    return {k:v for k,v in asdict(limits).items() if k!='fetched_at'}


def _ceiling(limits):
    total=getattr(limits,'effective_context_window',None)
    reserve=getattr(limits,'output_reserve',None)
    margin=getattr(limits,'safety_margin',None)
    if (type(total) is not int or total<=0 or type(reserve) is not int or reserve<0
            or type(margin) is not int or margin<0):
        raise ContextError('secondary_total_capacity_evidence_missing')
    additional=getattr(limits,'total_context_window',None)
    if additional is not None:
        if type(additional) is not int or additional<=0:
            raise ContextError('secondary_total_capacity_evidence_missing')
        total=min(total,additional)
    return total,reserve,margin


def plan_secondary_text(text,limits):
    """Return checkable conservative budgets for this and a future view round.

    A newly created view must fit as one unit on a later pass even if its text
    has a worse token/character ratio than today's input. The output character
    acceptance bound is already enforced independently at publication.
    """
    bounds=secondary_bounds(len(text))
    instructions=secondary_instructions(SECONDARY,len(text))
    input_tokens,method=count_input_tokens(instructions,text)
    total,reserve,margin=_ceiling(limits)
    output_chars=bounds['allowed_output_max_chars']
    if output_chars<1:
        raise ContextError('memory_unit_exceeds_secondary_output_budget')
    output_token_upper_bound=4*output_chars
    total_upper=input_tokens+output_token_upper_bound+reserve+margin
    next_instructions=secondary_instructions(SECONDARY,output_chars)
    next_input_upper=len(next_instructions.encode('utf-8'))+4*output_chars+32
    next_output_upper=4*secondary_bounds(output_chars)['allowed_output_max_chars']
    next_total_upper=next_input_upper+next_output_upper+reserve+margin
    input_fits=limits.fits(input_tokens)
    future_input_fits=limits.fits(next_input_upper)
    return {
        'version':'secondary-capacity-plan-v1',
        'input_chars':len(text),'input_tokens':input_tokens,'token_method':method,
        'allowed_output_max_chars':output_chars,
        'output_text_token_upper_bound':output_token_upper_bound,
        'additional_output_reserve_tokens':reserve,'token_safety_margin':margin,
        'effective_total_context_tokens':total,
        'total_with_output_upper_bound':total_upper,
        'future_view_input_token_upper_bound':next_input_upper,
        'future_view_output_token_upper_bound':next_output_upper,
        'future_view_total_token_upper_bound':next_total_upper,
        'unicode_character_byte_bound':4,
        'input_fits':input_fits,'future_view_input_fits':future_input_fits,
        'fits':input_fits and total_upper<=total and future_input_fits and next_total_upper<=total,
        'provider_output_maximum_asserted':False,
    }
