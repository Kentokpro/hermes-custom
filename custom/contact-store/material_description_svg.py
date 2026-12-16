"""Declarative SVG animation evidence without running animation or scripts.

Preserves the complete original XML and a static base rendering. It explicitly
does not claim temporal rendering; animation attributes remain in source text.
"""
from __future__ import annotations
import codecs
import copy
import re
from pathlib import Path
import tempfile
import xml.etree.ElementTree as ET
from material_description_contract import ContractError
import material_description_formats as formats

ANIMATION_TAGS=frozenset(('animate','animateMotion','animateTransform','set','mpath'))
LIMITATION='Static base rendering only; declarative animation is preserved in the original XML but was not executed or sampled over time.'

def _local(tag):
    return tag.rsplit('}',1)[-1] if isinstance(tag,str) else ''

def _source(raw):
    if raw.startswith((b'\xff\xfe',b'\xfe\xff')):encoding='utf-16'
    else:
        match=re.match(br'\s*<\?xml[^>]*\bencoding\s*=\s*["\']([A-Za-z0-9._-]{1,40})["\']',raw[:512])
        encoding=match.group(1).decode('ascii') if match else 'utf-8-sig'
    try:
        # Lookup/decoding never evaluates text or follows XML entities.
        codecs.lookup(encoding)
        return raw.decode(encoding,errors='strict')
    except (LookupError,UnicodeError) as exc:raise ContractError('svg_encoding_invalid') from exc

def _read(path):
    import document_parser as core
    if Path(path).stat().st_size>16*1024*1024:raise ContractError('svg_size_limit')
    raw=Path(path).read_bytes()
    try:root=core.xml(raw)
    except core.ExtractionError as exc:raise ContractError(exc.code) from exc
    if root.tag not in ('{http://www.w3.org/2000/svg}svg','svg'):
        raise ContractError('svg_root_invalid')
    count=0
    for item in root.iter():
        tag=_local(item.tag)
        if tag in ('script','foreignObject'):raise ContractError('svg_active_content_requires_adapter')
        if any(_local(key).lower().startswith('on') for key in item.attrib):
            raise ContractError('svg_active_content_requires_adapter')
        if tag in ANIMATION_TAGS:count+=1
    return root,_source(raw),count

def svg_page(row,path,cursor,reader,depth):
    import material_description_registry as registry
    root,text,count=_read(path)
    if not count:
        registry.validate_svg(path)
        return formats.office_converted_page(row,path,cursor,reader,'svg',depth)
    # An old static conversion cursor cannot suddenly acquire a different input.
    if cursor is not None and (cursor.get('mode')!='svg_declarative' or cursor.get('v')!=reader.READER):
        raise ContractError('reader_cursor_mode_changed')
    clean=copy.deepcopy(root)
    for parent in list(clean.iter()):
        for child in list(parent):
            if _local(child.tag) in ANIMATION_TAGS:parent.remove(child)
    with tempfile.TemporaryDirectory(prefix='ns-svg-static-') as tmp:
        sanitized=Path(tmp)/'static.svg'
        static=ET.tostring(clean,encoding='utf-8',xml_declaration=True)
        namespace=re.search(br'xmlns:([A-Za-z_][A-Za-z0-9_.-]*)="http://www.w3.org/2000/svg"',static)
        if namespace:
            prefix=namespace.group(1)
            static=static.replace(namespace.group(0),b'xmlns="http://www.w3.org/2000/svg" '+namespace.group(0),1)
            static=re.sub(br'(<[/]?)'+re.escape(prefix)+b':',br'\1',static)
        sanitized.write_bytes(static)
        # Existing strict validator still rejects external resources, embedded
        # rasters, event handlers, script and foreignObject before conversion.
        registry.validate_svg(sanitized)
        phase='source' if cursor is None else cursor.get('phase')
        if phase=='source':
            offset=reader._position(cursor,'offset')
            if offset>=len(text):raise ContractError('reader_cursor_invalid')
            end=min(offset+reader.TEXT_CHARS,len(text))
            part=dict(locator=f'svg:xml:chars:{offset}:{end}',text=text[offset:end],
                source_content='original_xml',declarative_animation_elements=count,
                animation_executed=False,render_scope='static_base_only',
                limitations=[LIMITATION])
            state=dict(v=reader.READER,mode='svg_declarative',
                phase='visual' if end==len(text) else 'source',
                offset=0 if end==len(text) else end,child=None)
            return reader._page([part],state,False)
        if phase!='visual':raise ContractError('reader_cursor_invalid')
        child=cursor.get('child')
        evidence=formats.office_converted_page(row,sanitized,child,reader,'svg',depth)
    parts=[dict(p,locator='svg:static_base/'+p['locator'],
        source_locator=p['locator'],render_scope='static_base_only',
        animation_executed=False,declarative_animation_elements=count,
        limitations=list(p.get('limitations',[]))+[LIMITATION]) for p in evidence['parts']]
    state=dict(v=reader.READER,mode='svg_declarative',phase='visual',offset=0,
        child=evidence['next_cursor'])
    return reader._inherit_structural(evidence,reader._page(parts,state,evidence['done'],
        complete=evidence['source_complete'],image_url=evidence.get('image_url'),
        metadata=evidence.get('allow_metadata_only',False)),'office_pdf',cursor)
