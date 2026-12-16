"""Bounded text grouping selected by the broker, with immutable replay policy.

No model, network, filesystem, or production mutation is performed here.
Old attempts replay their original one-part reader shape. New attempts mark the
policy in the server-owned next cursor so a retry reproduces the same evidence.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import re
import hashlib

from material_description_contract import ContractError, canonical

POLICY = "bounded-text-batch-v1"
ROW_FIELD = "_server_text_batch"
CURSOR_FIELD = "_text_batch_policy"
MAX_PARTS = 256
CELL_XML_FIELD = '_server_empty_xlsx_cell_v1'
XLSX_CELL_FIELDS = {'locator','text','needs_ocr','sheet','cell','cell_type','raw_value',
    'formula','formula_attributes','display_value','number_format_id','number_format'}
XLSX_WRAPPER_FIELDS = {'source_locator','archive_member_index','archive_member','archive_member_count',
    'archive_member_size','package_part','mail_part_index','mail_part_count','mail_content_type'}
_active = ContextVar("hermes_ext_description_text_batch", default=False)


@contextmanager
def reader_policy(row):
    """A recursive child inherits the parent; only the broker supplies the flag."""
    if ROW_FIELD not in row:
        yield
        return
    value = row[ROW_FIELD]
    if type(value) is not bool:
        raise ContractError("invalid_text_batch_policy")
    token = _active.set(value)
    try:
        yield
    finally:
        _active.reset(token)


def mark_cursor(cursor):
    if not _active.get():
        return cursor
    if not isinstance(cursor, dict):
        raise ContractError("text_batch_cursor_invalid")
    return dict(cursor, **{CURSOR_FIELD: POLICY})


def classification_cursor(cursor):
    """Copy only the known reader marker away; evidence/hash keep the original."""
    if not isinstance(cursor, dict) or CURSOR_FIELD not in cursor:
        return cursor
    if cursor[CURSOR_FIELD] != POLICY:
        raise ContractError('structural_cursor_policy_unknown')
    return {k:v for k,v in cursor.items() if k != CURSOR_FIELD}


def empty_xlsx_cell(part, *, wrapped=False, require_xml=True):
    """Prove absence of a cell value/formula, preserving formatting metadata.

    A sheet header, formula node (even empty/shared), non-empty cached value,
    unrecognized attribute, OCR leaf or unknown typed cell is never skipped.
    This says nothing about the sheet's visuals, drawings or later PDF phase.
    """
    if not isinstance(part,dict):return False
    extra={'source_route',CELL_XML_FIELD} | (XLSX_WRAPPER_FIELDS if wrapped else set())
    if not XLSX_CELL_FIELDS <= set(part) or set(part)-(XLSX_CELL_FIELDS|extra):return False
    if require_xml and (not isinstance(part.get(CELL_XML_FIELD),str) or not re.fullmatch('[0-9a-f]{64}',part[CELL_XML_FIELD])):return False
    if (part['text']!='' or part['raw_value']!='' or part['needs_ocr'] is not False
        or part['formula'] is not None or part['formula_attributes'] is not None
        or part['display_value'] is not None or part['cell_type'] not in ('n','inlineStr','str')):
        return False
    sheet,cell,loc=part['sheet'],part['cell'],part['locator']
    if not isinstance(sheet,str) or not sheet or len(sheet)>255 or not isinstance(cell,str) or not isinstance(loc,str):return False
    match=re.fullmatch(r'([A-Z]{1,3})([1-9][0-9]{0,6})',cell)
    if not match or int(match[2])>1048576:return False
    column=0
    for letter in match[1]:column=column*26+ord(letter)-64
    if column>16384:return False
    expected='xlsx:'+sheet+'!'+cell
    if loc!=expected and (not wrapped or not loc.endswith('/'+expected)):return False
    if part.get('source_route') not in (None,'native_office'):return False
    fmt_id,fmt=part['number_format_id'],part['number_format']
    if fmt_id is not None and (type(fmt_id) is not int or fmt_id<0):return False
    if fmt is not None and not isinstance(fmt,str):return False
    return True


def _raw_empty_cell(node,part,namespace):
    """Whitelist the original XML, including attributes not exported by parser."""
    if (node.tag!='{'+namespace+'}c' or set(node.attrib)-{'r','s','t'}
        or node.get('r')!=part['cell'] or node.get('t','n')!=part['cell_type']
        or (node.text or '').strip() or (node.tail or '').strip()):return False
    if 's' in node.attrib and not re.fullmatch('[0-9]+',node.attrib['s']):return False
    expected='is' if part['cell_type']=='inlineStr' else 'v'
    children=list(node)
    if len(children)>1:return False
    for child in children:
        if child.tag!='{'+namespace+'}'+expected or child.attrib or (child.tail or '').strip():return False
        if expected=='v':
            if len(child) or child.text not in (None,''):return False
        else:
            if (child.text or '').strip():return False
            for text in child:
                if (text.tag!='{'+namespace+'}t' or len(text) or text.text not in (None,'') or (text.tail or '').strip()
                    or set(text.attrib)-{'{http://www.w3.org/XML/1998/namespace}space'}
                    or text.get('{http://www.w3.org/XML/1998/namespace}space','default') not in ('default','preserve')):return False
    return True


def audit_empty_xlsx(path,parts,start,core):
    """Inspect only the next bounded run against its actual worksheet XML.

    Old attempts keep their exact evidence shape. Invalid or unfamiliar XML is
    left to normal processing; this helper never invents an empty-cell proof.
    """
    if not _active.get() or not 0<=start<len(parts) or not empty_xlsx_cell(parts[start],require_xml=False):return parts
    chosen=[];sheet=parts[start]['sheet']
    for index in range(start,min(len(parts),start+MAX_PARTS)):
        p=parts[index]
        if not empty_xlsx_cell(p,require_xml=False) or p['sheet']!=sheet:break
        chosen.append((index,p))
    package=core.Package(path)
    try:
        workbook=package.read_xml('xl/workbook.xml')
        rels=core.relationship_targets(package.read_xml('xl/_rels/workbook.xml.rels'),'xl')
        sheets=[s for s in workbook.findall('s:sheets/s:sheet',core.NS) if s.get('name')==sheet]
        if len(sheets)!=1:return parts
        source=rels.get(sheets[0].get('{'+core.NS['r']+'}id'))
        if not source:return parts
        tree=package.read_xml(source)
        wanted={p['cell'] for _,p in chosen};nodes={};duplicates=set()
        for node in tree.findall('s:sheetData/s:row/s:c',core.NS):
            address=node.get('r')
            if address not in wanted:continue
            if address in nodes:duplicates.add(address)
            nodes[address]=node
        updated=list(parts)
        def identity(node):
            return dict(tag=node.tag,attributes=dict(sorted(node.attrib.items())),text=node.text,
                        children=[identity(child) for child in node])
        for index,part in chosen:
            node=nodes.get(part['cell'])
            clean={k:v for k,v in part.items() if k!=CELL_XML_FIELD}
            if node is not None and part['cell'] not in duplicates and _raw_empty_cell(node,part,core.NS['s']):
                clean[CELL_XML_FIELD]=hashlib.sha256(canonical(dict(package_part=source,sheet=sheet,node=identity(node))).encode()).hexdigest()
            updated[index]=clean
        return updated
    finally:package.close()


def saved_part(db,row,job):
    return db.execute(
        '''SELECT next_cursor FROM public.hermes_ext_material_description_parts
           WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s''',
        (row['message_id'],row['version'],job['stage'],job['next_part'])).fetchone()


def exact_saved_page(db,row,job,page):
    """Leave an identical prior model claim to the normal retry/unknown gates."""
    saved=db.execute('''SELECT input_sha256,next_cursor,coverage,source_done,source_complete,allow_metadata_only
      FROM public.hermes_ext_material_description_parts
      WHERE message_id=%s AND source_version=%s AND stage=%s AND part_index=%s''',
      (row['message_id'],row['version'],job['stage'],job['next_part'])).fetchone()
    return saved is not None and saved == tuple(page[k] for k in
        ('input_sha256','next_cursor','coverage','done','source_complete','allow_metadata_only'))


def source_for_read(db, row, job):
    """Select the exact policy of an existing attempt, or the new policy.

    Reading the old part's next cursor avoids changing its request identity.
    The original row, source cursor, saved results and attempts are not mutated.
    """
    record = saved_part(db,row,job)
    if record is None:
        enabled = True
    else:
        cursor = record[0]
        if not isinstance(cursor, dict):
            raise ContractError("text_batch_replay_cursor_invalid")
        value = cursor.get(CURSOR_FIELD)
        if CURSOR_FIELD in cursor and value != POLICY:
            raise ContractError("text_batch_replay_policy_unknown")
        enabled = value == POLICY
    return dict(row, **{ROW_FIELD: enabled})


def _ordinary(part):
    if not isinstance(part, dict):
        return False
    text = part.get("text")
    return (
        isinstance(text, str) and bool(text.strip())
        and not part.get("needs_ocr")
        and not part.get("empty")
        and not part.get("verified_metadata")
        and part.get("member_status") in (None, "complete")
        and not any(str(key).startswith("_server_") for key in part)
    )


def parts_page(reader, parts, start, offset, *, empty_xlsx=False):
    """Group adjacent ordinary text without crossing a visual/technical leaf.

    Each original locator and field is retained. Existing long-part slicing is
    unchanged. A later bad part remains at the next cursor and fails normally.
    """
    first, position = reader._parts_page(parts, start, offset)
    selected = [first]
    empty_mode=bool(empty_xlsx and empty_xlsx_cell(first))
    if not _active.get() or not (_ordinary(first) or empty_mode):
        return selected, position
    text_chars = len(first["text"])
    while position[0] < len(parts) and len(selected) < MAX_PARTS:
        # A partial source part already fills the text budget.
        if position[1] or text_chars >= reader.TEXT_CHARS:
            break
        candidate=parts[position[0]]
        if empty_mode:
            eligible=empty_xlsx_cell(candidate) and candidate['sheet']==first['sheet']
        else:eligible=_ordinary(candidate)
        if not eligible:
            break
        try:
            item, after = reader._parts_page(parts, *position)
        except ContractError:
            break
        if text_chars + len(item["text"]) > reader.TEXT_CHARS:
            break
        proposed = selected + [item]
        evidence = dict(parts=proposed, coverage=[p["locator"] for p in proposed])
        if len(canonical(evidence)) > reader.PAGE_CHARS:
            break
        selected = proposed
        text_chars += len(item["text"])
        position = after
    return selected, position
