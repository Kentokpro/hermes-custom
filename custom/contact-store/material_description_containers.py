"""Bounded additional containers. Only broker-authorized originals enter here."""
from __future__ import annotations
import bz2
from contextlib import contextmanager
import email.policy
from email.parser import BytesParser
import gzip
import hashlib
import io
import json
import lzma
import os
from pathlib import Path, PurePosixPath
import subprocess
import tarfile
import tempfile
from material_description_contract import ContractError
import material_description_formats as formats

MAX_ENTRIES=50000
MAX_MAIL_BYTES=32*1024*1024
MAX_LISTING_BYTES=4*1024*1024


def _copy_bounded(source,target,expected=None):
    count=0
    with Path(target).open('xb') as out:
        for block in iter(lambda:source.read(1024*1024),b''):
            count+=len(block)
            if count>formats.MAX_MEMBER or (expected is not None and count>expected):
                raise ContractError('archive_expansion_limit')
            out.write(block)
    if expected is not None and count!=expected:
        raise ContractError('archive_member_size_mismatch')
    return count


def _sevenzip_list(path):
    if not Path(formats.SEVENZIP).is_file():
        raise ContractError('archive_dependency_missing')
    cmd=formats._sandbox_prefix()+['--dir','/input','--ro-bind',str(Path(path).resolve()),'/input/archive.7z',
        formats.SEVENZIP,'l','-slt','-ba','-sccUTF-8','--','/input/archive.7z']
    with tempfile.TemporaryDirectory(prefix='ns-7z-list-') as tmp:
        output=Path(tmp)/'listing'
        with output.open('xb') as stream:
            try:run=subprocess.run(cmd,stdin=subprocess.DEVNULL,stdout=stream,stderr=subprocess.DEVNULL,timeout=30)
            except subprocess.TimeoutExpired as exc:raise ContractError('archive_listing_timeout') from exc
        if output.stat().st_size>MAX_LISTING_BYTES:
            raise ContractError('archive_listing_limit')
        if run.returncode:
            raise ContractError('archive_listing_failed')
        try:raw=output.read_text(encoding='utf-8')
        except UnicodeError as exc:raise ContractError('archive_member_encoding_invalid') from exc
    entries=[];seen=set();total=0
    # Technical listing is not a shell script. Ambiguous/control-line names fail
    # closed; extraction is stdout to an application-owned temporary file.
    for block in raw.strip().split('\n\n') if raw.strip() else []:
        data={}
        for line in block.splitlines():
            if ' = ' not in line:
                raise ContractError('archive_listing_ambiguous')
            key,value=line.split(' = ',1)
            if key in data:
                raise ContractError('archive_listing_ambiguous')
            data[key]=value
        if 'Path' not in data or 'Size' not in data:
            raise ContractError('archive_listing_ambiguous')
        name=data['Path'];formats._safe_member(name)
        if name in seen:
            raise ContractError('unsafe_archive_member')
        seen.add(name)
        if len(seen)>MAX_ENTRIES:
            raise ContractError('archive_expansion_limit')
        if data.get('Encrypted')=='+':
            raise ContractError('encrypted_document')
        if any(data.get(k) for k in ('Symbolic Link','Hard Link')):
            raise ContractError('unsafe_archive_member')
        attributes=data.get('Attributes','')
        modes=[x for x in attributes.split() if len(x)==10]
        if any(x[0] not in ('-','d') for x in modes):
            raise ContractError('unsafe_archive_member')
        if 'l' in attributes.split()[-1:] or data.get('Folder')=='+':
            if data.get('Folder')=='+':continue
            raise ContractError('unsafe_archive_member')
        # 7z emits e.g. D drwxr-xr-x for directories.
        if attributes.startswith('D') or any(x.startswith('d') and len(x)==10 for x in attributes.split()):
            continue
        if any(x.startswith('l') and len(x)==10 for x in attributes.split()):
            raise ContractError('unsafe_archive_member')
        if not data['Size'].isascii() or not data['Size'].isdigit():
            raise ContractError('archive_listing_ambiguous')
        size=int(data['Size']);total+=size
        if size>formats.MAX_MEMBER or total>formats.MAX_EXPANDED:
            raise ContractError('archive_expansion_limit')
        entries.append(dict(name=name,size=size,crc=data.get('CRC')))
    return entries


def _sevenzip_extract(path,item,target):
    cmd=formats._sandbox_prefix()+['--dir','/input','--ro-bind',str(Path(path).resolve()),'/input/archive.7z',
        formats.SEVENZIP,'x','-so','-spd','-y','--','/input/archive.7z',item['name']]
    with Path(target).open('xb') as out:
        try:run=subprocess.run(cmd,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.DEVNULL,timeout=45)
        except subprocess.TimeoutExpired as exc:raise ContractError('archive_extraction_timeout') from exc
    if run.returncode or Path(target).stat().st_size!=item['size']:
        raise ContractError('archive_extraction_failed')
    if item.get('crc'):
        import zlib
        crc=0
        with Path(target).open('rb') as source:
            for block in iter(lambda:source.read(1024*1024),b''):crc=zlib.crc32(block,crc)
        if f'{crc & 0xffffffff:08X}'!=item['crc'].upper():
            raise ContractError('archive_member_checksum_mismatch')


@contextmanager
def archive_entries(path,kind):
    """Yield (canonical kind, members, extract callback); no member path writes."""
    path=Path(path)
    if kind in ('gzip','bzip2','xz'):
        # Detect a compressed TAR before treating the stream as one plain member.
        try:is_tar=tarfile.is_tarfile(path)
        except (OSError,tarfile.TarError):is_tar=False
        if is_tar:kind='tar'
    if kind=='tar':
        try:archive=tarfile.open(path,'r:*')
        except (OSError,tarfile.TarError) as exc:raise ContractError('archive_invalid') from exc
        with archive:
            items=[];seen=set();total=0
            for m in archive:
                normalized=m.name
                while normalized.startswith('./'):normalized=normalized[2:]
                if normalized in ('','.') and m.isdir():continue
                formats._safe_member(normalized,m.isdir())
                if normalized in seen or not (m.isfile() or m.isdir()):
                    raise ContractError('unsafe_archive_member')
                seen.add(normalized)
                if len(seen)>MAX_ENTRIES:raise ContractError('archive_expansion_limit')
                if m.isdir():continue
                total+=m.size
                if m.size>formats.MAX_MEMBER or total>formats.MAX_EXPANDED:
                    raise ContractError('archive_expansion_limit')
                items.append(dict(name=normalized,size=m.size,handle=m))
            def extract(item,target):
                source=archive.extractfile(item['handle'])
                if source is None:raise ContractError('archive_member_unreadable')
                with source:_copy_bounded(source,target,item['size'])
            yield 'tar',items,extract
    elif kind=='7z':
        items=_sevenzip_list(path)
        yield kind,items,lambda item,target:_sevenzip_extract(path,item,target)
    elif kind in ('gzip','bzip2','xz'):
        opener={'gzip':gzip.open,'bzip2':bz2.open,'xz':lzma.open}[kind]
        with tempfile.TemporaryDirectory(prefix='ns-compressed-stream-') as tmp:
            child=Path(tmp)/'stream'
            try:
                with opener(path,'rb') as stream:size=_copy_bounded(stream,child)
            except (OSError,EOFError,lzma.LZMAError) as exc:
                raise ContractError('compressed_stream_invalid') from exc
            item=dict(name='stream',size=size)
            def extract(item,target):
                with child.open('rb') as stream:_copy_bounded(stream,target,size)
            yield kind,[item],extract
    else:raise ContractError('archive_kind_unsupported')


def archive_page(row,path,cursor,reader,kind,depth):
    if depth>=formats.MAX_DEPTH:raise ContractError('archive_depth_limit')
    with archive_entries(path,kind) as (kind,items,extract):
        if cursor and (cursor.get('mode')!='extended_archive' or cursor.get('kind')!=kind):
            raise ContractError('reader_cursor_mode_changed')
        index=reader._position(cursor,'index')
        child_cursor=None if cursor is None else cursor.get('child')
        if not items:
            return reader._structural_page(reader._page([dict(locator=kind+':empty',text='',empty=True)],
                dict(v=reader.READER,mode='extended_archive',kind=kind,index=1,child=None),True),cursor)
        if index>=len(items):raise ContractError('reader_cursor_invalid')
        item=items[index]
        if kind in ('gzip','bzip2','xz'):
            name=PurePosixPath(str(row.get('file_name') or 'stream').replace('\\','/')).name
            suffix={ 'gzip':'.gz','bzip2':'.bz2','xz':'.xz'}[kind]
            child_name=(name[:-1] if kind=='gzip' and name.lower().endswith('.svgz') else
                        name[:-len(suffix)] if name.lower().endswith(suffix) else 'stream')
        else:child_name=item['name']
        with tempfile.TemporaryDirectory(prefix='ns-container-member-') as tmp:
            child=Path(tmp)/'member'
            extract(item,child)
            formats.pin_derived_identity(child,child_cursor)
            child_row=dict(kind='document',file_name=child_name,mime_type='',status='pending',method='')
            evidence=reader.read_page(child_row,child,child_cursor,_archive_depth=depth+1)
        prefix=f'{kind}:member:{index}:{child_name}'
        parts=[dict(p,locator=prefix+'/'+p['locator'],source_locator=prefix,
            archive_member_index=index,archive_member=child_name,archive_member_count=len(items),
            archive_member_size=item['size']) for p in evidence['parts']]
        state=dict(v=reader.READER,mode='extended_archive',kind=kind,
            index=index+1 if evidence['done'] else index,child=None if evidence['done'] else evidence['next_cursor'])
        return reader._inherit_structural(evidence,reader._page(parts,state,
            evidence['done'] and index+1==len(items),complete=evidence['source_complete'],
            image_url=evidence.get('image_url'),metadata=evidence.get('allow_metadata_only',False)),
            'archive',cursor)


def _mail_items(path):
    if Path(path).stat().st_size>MAX_MAIL_BYTES:
        raise ContractError('mail_size_limit')
    with Path(path).open('rb') as source:
        message=BytesParser(policy=email.policy.default).parse(source)
    if message.defects:
        raise ContractError('mail_structure_invalid')
    items=[]
    # Relevant message headers are content, not transport authentication.
    headers={key:str(message[key]) for key in ('From','To','Cc','Subject','Date','Message-ID') if message[key] is not None}
    if headers:
        items.append(dict(name='headers.json',mime='application/json',
                          payload=json.dumps(headers,ensure_ascii=False).encode('utf-8'),route='headers'))
    def leaves(part,path='0'):
        if part.get_content_type()=='message/rfc822':
            payload=part.get_payload()
            if not isinstance(payload,list):raise ContractError('mail_structure_invalid')
            for i,item in enumerate(payload):
                yield path+'-'+str(i),item,True
            return
        if part.is_multipart():
            payload=part.get_payload()
            if not isinstance(payload,list):raise ContractError('mail_structure_invalid')
            for i,item in enumerate(payload):yield from leaves(item,path+'-'+str(i))
            return
        yield path,part,False
    for ordinal,part,nested_message in leaves(message):
        if part.defects:raise ContractError('mail_structure_invalid')
        mime='message/rfc822' if nested_message else part.get_content_type()
        data=part.as_bytes(policy=email.policy.default) if nested_message else part.get_payload(decode=True)
        if part.defects:raise ContractError('mail_structure_invalid')
        if not isinstance(data,bytes):raise ContractError('mail_payload_invalid')
        if len(data)>formats.MAX_MEMBER:raise ContractError('archive_expansion_limit')
        name=part.get_filename()
        if not name:
            suffix={'text/plain':'.txt','text/html':'.html','text/calendar':'.ics',
                    'image/jpeg':'.jpg','image/png':'.png','application/pdf':'.pdf','message/rfc822':'.eml'}.get(mime,'.bin')
            name=f'part-{ordinal}'+suffix
        # A filename only labels a part; never selects its filesystem destination.
        name=PurePosixPath(str(name).replace('\\','/')).name
        if mime.startswith('text/'):
            charset=part.get_content_charset() or 'ascii'
            try:data=data.decode(charset,errors='strict').encode('utf-8')
            except (UnicodeError,LookupError) as exc:raise ContractError('mail_encoding_invalid') from exc
        items.append(dict(name=name,mime=mime,payload=data,route=f'mime:{ordinal}'))
        if len(items)>MAX_ENTRIES:raise ContractError('mail_part_limit')
    if not items:raise ContractError('mail_empty')
    return items


def mail_page(row,path,cursor,reader,depth):
    if depth>=formats.MAX_DEPTH:raise ContractError('archive_depth_limit')
    if cursor and cursor.get('mode')!='mail':raise ContractError('reader_cursor_mode_changed')
    items=_mail_items(path);index=reader._position(cursor,'index')
    if index>=len(items):raise ContractError('reader_cursor_invalid')
    item=items[index];child_cursor=None if cursor is None else cursor.get('child')
    with tempfile.TemporaryDirectory(prefix='ns-mail-part-') as tmp:
        child=Path(tmp)/'part';child.write_bytes(item['payload'])
        formats.pin_derived_identity(child,child_cursor)
        child_row=dict(kind='document',file_name=item['name'],mime_type=item['mime'],status='pending',method='')
        evidence=reader.read_page(child_row,child,child_cursor,_archive_depth=depth+1)
    prefix='mail:'+item['route']+':'+str(index)
    parts=[dict(p,locator=prefix+'/'+p['locator'],source_locator=prefix,
                mail_part_index=index,mail_part_count=len(items),mail_content_type=item['mime'])
           for p in evidence['parts']]
    state=dict(v=reader.READER,mode='mail',index=index+1 if evidence['done'] else index,
               child=None if evidence['done'] else evidence['next_cursor'])
    return reader._inherit_structural(evidence,reader._page(parts,state,
        evidence['done'] and index+1==len(items),complete=evidence['source_complete'],
        image_url=evidence.get('image_url'),metadata=evidence.get('allow_metadata_only',False)),
        'archive',cursor)
