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
from .model import ModelLimits, count_input_tokens
from .prompts import SECONDARY

CAPACITY_REASONS = (
    'fresh_context_at_secondary_threshold',
    'memory_unit_exceeds_secondary_output_budget',
    'memory_unit_exceeds_model_window',
    'secondary_pass_no_token_progress',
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
    """Bound the admitted request using the accepted maximum, not its target.

    A weak but smaller output is accepted. Its actual next-request capacity is
    checked after receipt, instead of assuming every result shrinks by 22%.
    Future worst-case estimates remain diagnostic and never enlarge limits.
    """
    secondary_bounds(len(text))
    instructions=secondary_instructions(SECONDARY,len(text))
    input_tokens,method=count_input_tokens(instructions,text)
    total,reserve,margin=_ceiling(limits)
    output_chars=len(text)-1
    if output_chars<1:
        raise ContextError('memory_unit_exceeds_secondary_output_budget')
    output_token_upper_bound=4*output_chars
    total_upper=input_tokens+output_token_upper_bound+reserve+margin
    next_instructions=secondary_instructions(SECONDARY,output_chars)
    next_input_upper=len(next_instructions.encode('utf-8'))+4*output_chars+32
    next_output_upper=4*max(0,output_chars-1)
    next_total_upper=next_input_upper+next_output_upper+reserve+margin
    input_fits=limits.fits(input_tokens)
    future_input_fits=limits.fits(next_input_upper)
    return {
        'version':'secondary-capacity-plan-v2',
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
        'fits':input_fits and total_upper<=total,
        'actual_result_capacity_check_required':True,
        'provider_output_maximum_asserted':False,
    }


def validate_secondary_result_capacity(result_text, limits):
    """Validate an observed segment against the unchanged route budget."""
    if isinstance(limits,dict):
        try:
            limits=ModelLimits(**limits)
        except (TypeError,ValueError):
            raise ContextError('secondary_result_capacity_evidence_invalid') from None
    if not isinstance(result_text,str) or not result_text:
        raise ContextError('secondary_result_capacity_invalid')
    if len(result_text)==1:
        # A minimal accepted segment cannot shrink again on its own. It can
        # still be retained or combined with a later segment without a retry.
        total,reserve,margin=_ceiling(limits)
        tokens,method=count_input_tokens(secondary_instructions(SECONDARY,1),result_text)
        capacity={'version':'secondary-result-capacity-v1','input_chars':1,
            'input_tokens':tokens,'token_method':method,'terminal_minimal_segment':True,
            'fits':limits.fits(tokens) and tokens+reserve+margin<=total}
    else:
        capacity=plan_secondary_text(result_text,limits)
    if not capacity['fits']:
        raise ContextError('secondary_result_exceeds_next_capacity')
    return capacity
