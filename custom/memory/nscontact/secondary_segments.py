"""Durable, whole-segment secondary passes over an immutable memory prefix.

The database still stores one complete prefix view for existing context
readers. A model produces only one selected interval; publication composes its
verified result with unchanged prefix/suffix slices of the previous view.
No model call, source permission, or mutation is performed in this module.
"""
from __future__ import annotations

from .core import ContextError, canonical_json, digest
from .model import count_input_tokens
from .secondary_planning import plan_secondary_text

SEPARATOR='\n\n'
MANIFEST_VERSION='memory-view-v2'


def _ids(values):
    if not isinstance(values,list):
        raise ContextError('secondary_segment_identity_invalid')
    result=[str(value) for value in values]
    if not result or len(result)!=len(set(result)):
        raise ContextError('secondary_segment_identity_invalid')
    return result


def _text(units):
    return SEPARATOR.join(unit['text'] for unit in units)


def _tokens(text):
    return count_input_tokens('',text)


def _view_units(blocks,view):
    if not view:return []
    all_ids=[str(block['id']) for block in blocks]
    ids=_ids(view.get('covered_block_ids'))
    text=view.get('summary_text')
    if ids!=all_ids[:len(ids)]:raise ContextError('secondary_view_not_prefix')
    if not isinstance(text,str) or not text or digest(text)!=view.get('summary_sha256'):
        raise ContextError('secondary_view_hash_mismatch')
    layout=(view.get('metadata') or {}).get('secondary_segments')
    if layout is None:
        return [{'ids':ids,'text':text,'view_id':str(view['id']),
                 'first_ordinal':1,'last_ordinal':len(ids),'start_char':0,'end_char':len(text)}]
    if not isinstance(layout,dict) or layout.get('version')!=1 or not isinstance(layout.get('segments'),list):
        raise ContextError('secondary_segment_layout_invalid')
    units=[];seen=[];offset=0
    for item in layout['segments']:
        if not isinstance(item,dict):raise ContextError('secondary_segment_layout_invalid')
        block_ids=_ids(item.get('block_ids'));start=item.get('start_char');chars=item.get('chars')
        if type(start) is not int or type(chars) is not int or chars<=0 or start!=offset:
            raise ContextError('secondary_segment_layout_invalid')
        fragment=text[start:start+chars]
        if len(fragment)!=chars or digest(fragment)!=item.get('sha256'):
            raise ContextError('secondary_segment_hash_mismatch')
        first=len(seen)+1;seen.extend(block_ids)
        units.append({'ids':block_ids,'text':fragment,'view_id':str(view['id']),
                      'first_ordinal':first,'last_ordinal':len(seen),
                      'start_char':start,'end_char':start+chars})
        offset=start+chars+len(SEPARATOR)
    if seen!=ids or _text(units)!=text:
        raise ContextError('secondary_segment_coverage_invalid')
    return units


def memory_units(blocks,view=None):
    """Return ordered units with exact primary coverage and verified slices."""
    units=_view_units(blocks,view)
    covered=sum(len(unit['ids']) for unit in units)
    for ordinal,block in enumerate(blocks[covered:],covered+1):
        text=block.get('summary_text')
        if not isinstance(text,str) or not text or digest(text)!=block.get('summary_sha256'):
            raise ContextError('secondary_primary_hash_mismatch')
        units.append({'ids':[str(block['id'])],'text':text,'view_id':None,
                      'first_ordinal':ordinal,'last_ordinal':ordinal,
                      'start_char':None,'end_char':None})
    return units


def _prefix_units(units,through):
    selected=[unit for unit in units if unit['last_ordinal']<=through]
    if sum(len(unit['ids']) for unit in selected)!=through:
        raise ContextError('secondary_pass_boundary_invalid')
    return selected


def _new_pass(blocks,units,number,cursor):
    count,method=_tokens(_text(units))
    return {'version':1,'number':number,'target_through_ordinal':len(blocks),
            'processed_through_ordinal':cursor,'start_memory_tokens':count,
            'token_method':method,'target_block_ids_sha256':digest(canonical_json([str(b['id']) for b in blocks]))}


def _saved_pass(blocks,view,units):
    previous=(view.get('metadata') or {}).get('secondary_pass') if view else None
    if previous is None:return None
    required={'version','number','target_through_ordinal','processed_through_ordinal',
              'start_memory_tokens','token_method','target_block_ids_sha256'}
    if not isinstance(previous,dict) or set(previous)!=required or previous.get('version')!=1:
        raise ContextError('secondary_pass_state_invalid')
    for key in ('number','target_through_ordinal','processed_through_ordinal','start_memory_tokens'):
        if type(previous[key]) is not int or previous[key]<0:
            raise ContextError('secondary_pass_state_invalid')
    target=previous['target_through_ordinal'];cursor=previous['processed_through_ordinal']
    if not (previous['number']>0 and 0<target<=len(blocks) and 0<cursor<=target):
        raise ContextError('secondary_pass_state_invalid')
    if digest(canonical_json([str(b['id']) for b in blocks[:target]]))!=previous['target_block_ids_sha256']:
        raise ContextError('secondary_pass_source_changed')
    _prefix_units(units,cursor)
    return previous


def has_incomplete_secondary_pass(blocks,view):
    """Only an explicitly persisted v2 pass continues below the start threshold."""
    if not view or (view.get('metadata') or {}).get('secondary_pass') is None:return False
    previous=_saved_pass(blocks,view,memory_units(blocks,view))
    return previous['processed_through_ordinal']<previous['target_through_ordinal']


def _next_pass(blocks,view,units):
    previous=_saved_pass(blocks,view,units)
    if previous is None:
        # A legacy view has already processed its prefix. Finish its untouched
        # tail before recompressing that prefix. A fully covered legacy view
        # begins a new pass when the caller observes real budget pressure.
        covered=len(view['covered_block_ids']) if view else 0
        return _new_pass(blocks,units,1,covered if covered<len(blocks) else 0)
    target=previous['target_through_ordinal'];cursor=previous['processed_through_ordinal']
    if cursor<target:return dict(previous)
    if len(blocks)>target:
        # New primary blocks are processed before any old completed interval
        # is selected again. They do not reset an in-progress frozen pass.
        return _new_pass(blocks,units,previous['number']+1,target)
    current,method=_tokens(_text(_prefix_units(units,target)))
    if method!=previous['token_method']:
        raise ContextError('secondary_pass_token_method_changed')
    if current>=previous['start_memory_tokens']:
        raise ContextError('secondary_pass_no_token_progress')
    return _new_pass(blocks,units,previous['number']+1,0)


def _composition(blocks,view,units,first,last):
    base_units=[unit for unit in units if unit['view_id'] is not None]
    before=[unit for unit in base_units if unit['last_ordinal']<first]
    after=[unit for unit in base_units if unit['first_ordinal']>last]
    base_text=view['summary_text'] if view else ''
    return {'version':'secondary-composition-v1',
            'base_view_id':str(view['id']) if view else None,
            'base_view_sha256':view['summary_sha256'] if view else None,
            'prefix_chars':len(_text(before)),
            'suffix_from_char':after[0]['start_char'] if after else len(base_text)}


def select_secondary(blocks,view,limits):
    if not blocks:return None
    units=memory_units(blocks,view);progress=_next_pass(blocks,view,units)
    cursor=progress['processed_through_ordinal'];target=progress['target_through_ordinal']
    remaining=[unit for unit in units if cursor<unit['first_ordinal'] and unit['last_ordinal']<=target]
    if not remaining or remaining[0]['first_ordinal']!=cursor+1:
        raise ContextError('secondary_pass_boundary_invalid')
    selected=[];capacity=None
    for unit in remaining:
        proposal=_text(selected+[unit])
        if len(proposal)<2:
            selected.append(unit);continue
        candidate=plan_secondary_text(proposal,limits)
        if not candidate['fits']:
            if not selected:
                raise ContextError('memory_unit_exceeds_secondary_output_budget'
                                   if candidate['input_fits'] else 'memory_unit_exceeds_model_window')
            break
        selected.append(unit);capacity=candidate
    if capacity is None:raise ContextError('memory_unit_exceeds_secondary_output_budget')
    first=selected[0]['first_ordinal'];last=selected[-1]['last_ordinal']
    selected_ids=[value for unit in selected for value in unit['ids']]
    covered=max(last,len(view['covered_block_ids']) if view else 0)
    text=_text(selected);progress=dict(progress,processed_through_ordinal=last)
    evidence={'version':MANIFEST_VERSION,'block_ids':[str(b['id']) for b in blocks[:covered]],
        'blocks':[{'id':str(b['id']),'summary_sha256':b['summary_sha256']} for b in blocks[:covered]],
        'input_view_id':str(view['id']) if view else None,
        'input_view_sha256':view['summary_sha256'] if view else None,
        'text_hash':digest(text),'chars':len(text),'capacity_plan':capacity,
        'selection':{'first_ordinal':first,'last_ordinal':last,'block_ids':selected_ids},
        'composition':_composition(blocks,view,units,first,last),'secondary_pass':progress}
    return text,evidence


def _validate_secondary_manifest(blocks,base_view,manifest,*,expected_input_text=None):
    """Check a frozen request against immutable inputs, without reselection."""
    if not isinstance(manifest,dict) or manifest.get('version') not in ('memory-view-v1',MANIFEST_VERSION):
        raise ContextError('secondary_composition_manifest_invalid')
    if manifest['version']=='memory-view-v1':
        # Saved pre-upgrade requests contain one complete cumulative prefix.
        # They remain valid under their original input contract, without
        # inventing a pass cursor or rewriting the historical receipt.
        covered_ids=_ids(manifest.get('block_ids'))
        covered=len(covered_ids)
        if covered_ids!=[str(block['id']) for block in blocks[:covered]]:
            raise ContextError('secondary_composition_coverage_invalid')
        units=memory_units(blocks,base_view)
        input_text=_text(_prefix_units(units,covered))
        if (manifest.get('input_view_id')!=(str(base_view['id']) if base_view else None)
                or manifest.get('input_view_sha256')!=(base_view['summary_sha256'] if base_view else None)):
            raise ContextError('secondary_composition_base_mismatch')
        if (manifest.get('text_hash')!=digest(input_text) or manifest.get('chars')!=len(input_text)
                or (expected_input_text is not None and expected_input_text!=input_text)):
            raise ContextError('secondary_composition_input_mismatch')
        declared=[{'id':str(block['id']),'summary_sha256':block['summary_sha256']} for block in blocks[:covered]]
        if manifest.get('blocks')!=declared:
            raise ContextError('secondary_composition_source_hash_changed')
        return {'version':'memory-view-v1','covered_block_ids':covered_ids}
    units=memory_units(blocks,base_view);selection=manifest.get('selection')
    if not isinstance(selection,dict) or set(selection)!={'first_ordinal','last_ordinal','block_ids'}:
        raise ContextError('secondary_composition_selection_invalid')
    first=selection['first_ordinal'];last=selection['last_ordinal']
    if type(first) is not int or type(last) is not int or not 0<first<=last<=len(blocks):
        raise ContextError('secondary_composition_selection_invalid')
    selected=[unit for unit in units if first<=unit['first_ordinal'] and unit['last_ordinal']<=last]
    selected_ids=[value for unit in selected for value in unit['ids']]
    expected_ids=[str(block['id']) for block in blocks[first-1:last]]
    if selected_ids!=expected_ids or selected_ids!=selection['block_ids']:
        raise ContextError('secondary_composition_selection_invalid')
    input_text=_text(selected)
    if (manifest.get('text_hash')!=digest(input_text) or manifest.get('chars')!=len(input_text)
            or (expected_input_text is not None and expected_input_text!=input_text)):
        raise ContextError('secondary_composition_input_mismatch')
    composition=_composition(blocks,base_view,units,first,last)
    if (manifest.get('composition')!=composition
            or manifest.get('input_view_id')!=composition['base_view_id']
            or manifest.get('input_view_sha256')!=composition['base_view_sha256']):
        raise ContextError('secondary_composition_base_mismatch')
    progress=manifest.get('secondary_pass')
    if not isinstance(progress,dict) or type(progress.get('target_through_ordinal')) is not int:
        raise ContextError('secondary_pass_state_invalid')
    target=progress['target_through_ordinal']
    if not last<=target<=len(blocks):raise ContextError('secondary_pass_state_invalid')
    expected_progress=_next_pass(blocks[:target],base_view,memory_units(blocks[:target],base_view))
    if (first!=expected_progress['processed_through_ordinal']+1
            or progress!=dict(expected_progress,processed_through_ordinal=last)):
        raise ContextError('secondary_pass_cursor_changed')
    before=[unit for unit in units if unit['view_id'] is not None and unit['last_ordinal']<first]
    after=[unit for unit in units if unit['view_id'] is not None and unit['first_ordinal']>last]
    output_units=before+[{'ids':selected_ids}]+after
    covered_ids=[value for unit in output_units for value in unit['ids']]
    if covered_ids!=[str(b['id']) for b in blocks[:len(covered_ids)]] or manifest.get('block_ids')!=covered_ids:
        raise ContextError('secondary_composition_coverage_invalid')
    declared=[{'id':str(b['id']),'summary_sha256':b['summary_sha256']} for b in blocks[:len(covered_ids)]]
    if manifest.get('blocks')!=declared:raise ContextError('secondary_composition_source_hash_changed')
    return {'version':MANIFEST_VERSION,'covered_block_ids':covered_ids,
        'composition':composition,'selection':selection,'progress':progress,
        'before':before,'after':after,'selected_ids':selected_ids}


def validate_secondary_input(blocks,base_view,manifest,input_text,input_sha256):
    """Validate an exact saved request before dispatch; no database or model I/O."""
    if not isinstance(input_text,str) or digest(input_text)!=input_sha256:
        raise ContextError('secondary_dispatch_input_hash_mismatch')
    proof=_validate_secondary_manifest(blocks,base_view,manifest,expected_input_text=input_text)
    return {'version':proof['version'],'input_sha256':input_sha256,'input_chars':len(input_text),
        'covered_block_ids':proof['covered_block_ids']}


def compose_secondary_view(blocks,base_view,manifest,result_text,*,expected_input_text=None):
    """Reconstruct and verify every retained slice before composing publication."""
    if not isinstance(result_text,str) or not result_text:
        raise ContextError('secondary_composition_result_invalid')
    proof=_validate_secondary_manifest(blocks,base_view,manifest,expected_input_text=expected_input_text)
    if proof['version']=='memory-view-v1':
        return {'summary_text':result_text,'covered_block_ids':proof['covered_block_ids'],'metadata':{}}
    output_units=proof['before']+[{'ids':proof['selected_ids'],'text':result_text}]+proof['after']
    text=_text(output_units);segments=[];offset=0
    for unit in output_units:
        fragment=unit['text']
        segments.append({'block_ids':unit['ids'],'start_char':offset,'chars':len(fragment),'sha256':digest(fragment)})
        offset+=len(fragment)+len(SEPARATOR)
    return {'summary_text':text,'covered_block_ids':proof['covered_block_ids'],'metadata':{
        'secondary_composition':dict(proof['composition'],selection=proof['selection']),
        'secondary_segments':{'version':1,'segments':segments},'secondary_pass':dict(proof['progress'])}}
