"""CHM resource reader: HTML/images plus explicit index-stream metadata.

No HTML, script, object or executable is run. 7-Zip only lists/extracts in the
existing networkless sandbox. Internal index streams never masquerade as prose.
"""
from __future__ import annotations
import hashlib
import codecs
import re
import json
from pathlib import Path
import tempfile
from material_description_contract import ContractError
import material_description_formats as formats

# Reserved CHM navigation/index streams observed in the documented container
# family. An arbitrary binary member is NOT covered by this list.
SYSTEM_NAMES = frozenset((
 '#ITBITS','#SYSTEM','#IDXHDR','#TOPICS','#URLTBL','#URLSTR','#STRINGS','#WINDOWS',
 '$FIftiMain','$OBJINST','$WWAssociativeLinks','$WWKeywordLinks',
 '$WWAssociativeLinks/BTree','$WWAssociativeLinks/Data','$WWAssociativeLinks/Map',
 '$WWAssociativeLinks/Property','$WWKeywordLinks/BTree','$WWKeywordLinks/Data',
 '$WWKeywordLinks/Map','$WWKeywordLinks/Property',
))

def _header(path):
    with Path(path).open('rb') as stream: raw=stream.read(12)
    if len(raw)!=12 or raw[:4]!=b'ITSF' or int.from_bytes(raw[4:8],'little') not in (2,3):
        raise ContractError('chm_header_invalid')
    size=int.from_bytes(raw[8:12],'little')
    if size<0x58 or size>Path(path).stat().st_size:
        raise ContractError('chm_header_invalid')
    return dict(version=int.from_bytes(raw[4:8],'little'),header_bytes=size)


def _text_resource(path,name):
    if Path(name).suffix.lower() not in ('.htm','.html','.hhc','.hhk'):
        return name,'',{}
    raw=Path(path).read_bytes()
    tags=re.findall(br'<meta\b[^>]*>',raw[:4096],re.I)
    labels=[]
    for tag in tags:
        labels.extend(re.findall(br'charset\s*=\s*["\x27]?([A-Za-z0-9._-]+)',tag,re.I))
    try:
        names={codecs.lookup(label.decode('ascii')).name for label in labels}
        if len(names)>1:raise ContractError('chm_html_charset_conflict')
        encoding=next(iter(names)) if names else ('utf-16' if raw.startswith((b'\xff\xfe',b'\xfe\xff')) else 'utf-8-sig')
        if encoding not in ('utf-8','utf-8-sig','utf-16','utf-16-le','utf-16-be','iso8859-1','cp1252','cp1251','ascii','koi8-r','koi8-u'):
            raise ContractError('chm_html_charset_unsupported')
        text=raw.decode(encoding,errors='strict')
    except (LookupError,UnicodeError) as exc:raise ContractError('chm_html_encoding_invalid') from exc
    if '\x00' in text:raise ContractError('chm_html_encoding_invalid')
    evidence=dict(original_resource_sha256=hashlib.sha256(raw).hexdigest(),
        source_encoding=encoding,encoding_basis='declared_meta_charset' if names else 'unicode_bytes',
        source_content='complete_html_source')
    Path(path).write_bytes(text.encode('utf-8'))
    return 'chm-resource.txt','text/plain',evidence

def chm_page(row,path,cursor,reader,depth):
    from material_description_containers import _sevenzip_list,_sevenzip_extract
    if depth>=formats.MAX_DEPTH:raise ContractError('archive_depth_limit')
    header=_header(path)
    if cursor is not None and (cursor.get('mode')!='chm' or cursor.get('v')!=reader.READER):
        raise ContractError('reader_cursor_mode_changed')
    items=_sevenzip_list(path)
    system=[x for x in items if x['name'] in SYSTEM_NAMES]
    content=[x for x in items if x['name'] not in SYSTEM_NAMES]
    phase='indices' if cursor is None else cursor.get('phase')
    if phase not in ('indices','content'):raise ContractError('reader_cursor_invalid')
    if phase=='indices':
        if cursor is not None:raise ContractError('reader_cursor_invalid')
        descriptors=[]
        with tempfile.TemporaryDirectory(prefix='ns-chm-indices-') as tmp:
            for number,item in enumerate(system):
                if item['name'] in ('$WWAssociativeLinks','$WWKeywordLinks') and item['size']==0 and any(x['name'].startswith(item['name']+'/') for x in system):
                    descriptors.append(dict(name=item['name'],entry_kind='index_namespace',
                        child_count=sum(x['name'].startswith(item['name']+'/') for x in system),
                        interpretation='container_index_metadata_only',content_interpreted=False))
                    continue
                target=Path(tmp)/str(number)
                _sevenzip_extract(path,item,target)
                with target.open('rb') as stream:sha=hashlib.file_digest(stream,'sha256').hexdigest()
                descriptors.append(dict(name=item['name'],size_bytes=item['size'],sha256=sha,
                    interpretation='container_index_metadata_only',content_interpreted=False))
        part=dict(locator='chm:container:indices',text='',verified_metadata=True,
            properties=dict(format='Compiled HTML Help',header=header,
                content_resource_count=len(content),system_streams=descriptors,executed=False,
                interpretation='container_inventory_and_index_metadata_only'),
            limitations=['Internal search/navigation indices are inventoried and hashed, not interpreted as document text. HTML and image resources are processed separately.'])
        state=dict(v=reader.READER,mode='chm',phase='content',index=0,child=None)
        return reader._page([part],state,not content,metadata=True)
    index=reader._position(cursor,'index')
    if index>=len(content):raise ContractError('reader_cursor_invalid')
    item=content[index]
    child_cursor=cursor.get('child')
    with tempfile.TemporaryDirectory(prefix='ns-chm-resource-') as tmp:
        target=Path(tmp)/'member'
        _sevenzip_extract(path,item,target)
        child_name,child_mime,source_evidence=_text_resource(target,item['name'])
        formats.pin_derived_identity(target,child_cursor)
        child_row=dict(kind='document',file_name=child_name,mime_type=child_mime,status='pending',method='')
        child=reader.read_page(child_row,target,child_cursor,_archive_depth=depth+1)
    prefix=f"chm:resource:{index}:{item['name']}"
    parts=[dict(p,locator=prefix+'/'+p['locator'],source_locator=prefix,
        chm_resource_index=index,chm_resource_count=len(content),chm_resource=item['name'],
        chm_resource_size=item['size'],**source_evidence) for p in child['parts']]
    state=dict(v=reader.READER,mode='chm',phase='content',
        index=index+1 if child['done'] else index,
        child=None if child['done'] else child['next_cursor'])
    return reader._inherit_structural(child,reader._page(parts,state,
        child['done'] and index+1==len(content),complete=child['source_complete'],
        image_url=child.get('image_url'),metadata=child.get('allow_metadata_only',False)),
        'archive',cursor)
