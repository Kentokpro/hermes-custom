"""Additional readers for verified originals; no external fetch or execution.

The caller supplies authorization and an immutable hash. External conversion is
inside a filesystem/network namespace; missing isolation fails closed.
"""
from __future__ import annotations
import base64
from contextlib import contextmanager
import fcntl
import hashlib
import importlib.metadata
import io
import json
import os
from pathlib import Path,PurePosixPath
import shutil
import stat
import sys
import subprocess
import tempfile
import time
import zipfile
from urllib.parse import urlsplit,urlunsplit
from material_description_contract import ContractError,canonical

VERSION='description-formats-v1'
CACHE=Path('/var/cache/hermes_ext-description-formats')
MAX_MEMBER=128*1024*1024
MAX_EXPANDED=512*1024*1024
MAX_DEPTH=3
CACHE_TTL=86400
BWRAP='/usr/bin/bwrap'
SOFFICE='/usr/bin/libreoffice'
SEVENZIP='/usr/bin/7z'
DEPENDENCIES=Path('/opt/hermes_ext/description-format-deps/description-completion-20261116/site-packages')

def activate_dependencies():
    # Fixed root-managed overlay only; never import caller-controlled paths.
    if not DEPENDENCIES.exists():return False
    for directory in (DEPENDENCIES,*DEPENDENCIES.parents):
        info=directory.lstat()
        if stat.S_ISLNK(info.st_mode) or info.st_uid!=0 or info.st_mode & 0o022:
            raise ContractError('format_dependency_permissions')
    value=str(DEPENDENCIES)
    if value not in sys.path:sys.path.insert(0,value)
    return True
MACRO_CONFIG='''<?xml version="1.0" encoding="UTF-8"?>
<oor:items xmlns:oor="http://openoffice.org/2001/registry">
<item oor:path="/org.openoffice.Office.Common/Security/Scripting"><prop oor:name="MacroSecurityLevel" oor:op="fuse"><value>3</value></prop><prop oor:name="DisableMacrosExecution" oor:op="fuse"><value>true</value></prop><prop oor:name="SecureURL" oor:op="fuse"><value/></prop></item>
<item oor:path="/org.openoffice.Office.Calc/Content/Update"><prop oor:name="Link" oor:op="fuse"><value>0</value></prop></item>
</oor:items>'''


def dependency_readiness():
    activate_dependencies()
    packages={}
    for name in ('pillow-heif','rarfile'):
        try:packages[name]=importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:packages[name]=None
    return dict(packages=packages,executables={p:os.path.isfile(p) and os.access(p,os.X_OK)
        for p in (BWRAP,SOFFICE,SEVENZIP)},cache_exists=CACHE.is_dir())


def heif_header(header):
    return len(header)>=12 and header[4:8]==b'ftyp' and header[8:12] in (
        b'heic',b'heix',b'hevc',b'hevx',b'heim',b'heis',b'mif1',b'msf1',b'avif',b'avis')


def register_heif():
    activate_dependencies()
    try:
        from pillow_heif import register_heif_opener
    except ImportError as exc:raise ContractError('heif_dependency_missing') from exc
    register_heif_opener(thumbnails=False)


def _sandbox_prefix():
    if not Path(BWRAP).is_file():raise ContractError('format_sandbox_dependency_missing')
    cmd=[BWRAP,'--die-with-parent','--new-session','--unshare-all','--clearenv',
         '--setenv','PATH','/usr/bin:/bin','--setenv','HOME','/tmp/home',
         '--setenv','LANG','C.UTF-8','--setenv','SAL_USE_VCLPLUGIN','svp']
    for name in ('/usr','/lib','/lib64','/bin'):
        p=Path(name)
        if p.is_symlink():cmd+=['--symlink',os.readlink(p),name]
        elif p.exists():cmd+=['--ro-bind',name,name]
    cmd+=['--dir','/etc']
    for configuration in ('/etc/fonts','/etc/libreoffice'):
        if Path(configuration).is_dir():cmd+=['--ro-bind',configuration,configuration]
    cmd+=['--proc','/proc','--dev','/dev','--tmpfs','/tmp']
    return cmd


def sandbox_probe():
    result=subprocess.run(_sandbox_prefix()+['/usr/bin/true'],stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=10)
    if result.returncode:raise ContractError('format_sandbox_unavailable')
    return True


def _private_directory(path):
    info=path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)!=0o700:
        raise ContractError('format_cache_permissions')
    if any(p.is_symlink() for p in (path,*path.parents)):raise ContractError('format_cache_symlink')


def _read_private(path):
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if info.st_size>MAX_MEMBER:raise ContractError('format_cache_size')
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)!=0o600:
            raise ContractError('format_cache_permissions')
        return stream.read()


def _expire_cache():
    now=time.time()
    for directory in CACHE.iterdir():
        if not directory.is_dir() or directory.is_symlink() or now-directory.stat().st_mtime<CACHE_TTL:continue
        if len(directory.name)!=64 or any(c not in '0123456789abcdef' for c in directory.name):continue
        fd=os.open(directory/'lock',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        try:
            try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:continue
            _private_directory(directory)
            shutil.rmtree(directory)
        finally:os.close(fd)


@contextmanager
def converted_pdf(path,kind):
    """Persist only a bounded temporary conversion; exact original remains elsewhere."""
    if kind not in ('doc','docx','xlsx','pptx','xls','ppt','odt','ods','odp','odg','fodt','fods','fodp','fodg','rtf','svg'):
        raise ContractError('office_conversion_kind_invalid')
    if not Path(SOFFICE).is_file():raise ContractError('office_conversion_dependency_missing')
    _private_directory(CACHE)
    tool=subprocess.run(_sandbox_prefix()+[SOFFICE,'--version'],stdin=subprocess.DEVNULL,capture_output=True,text=True,timeout=10,check=True).stdout.strip()
    digest=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):digest.update(block)
    key=hashlib.sha256(canonical([VERSION,tool,kind,digest.hexdigest()]).encode()).hexdigest()
    directory=CACHE/key
    # Serialize cleanup and acquisition, so an expired directory cannot be
    # deleted between a second reader opening its lock and acquiring it.
    maintenance=os.open(CACHE/'.maintenance',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    try:
        fcntl.flock(maintenance,fcntl.LOCK_EX);_expire_cache()
        directory.mkdir(mode=0o700,exist_ok=True);_private_directory(directory)
        fd=os.open(directory/'lock',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        try:fcntl.flock(fd,fcntl.LOCK_EX)
        except BaseException:os.close(fd);raise
    finally:os.close(maintenance)
    try:
        pdf=directory/'converted.pdf';receipt=directory/'receipt.json'
        valid=False
        if pdf.exists() and receipt.exists():
            try:
                metadata=json.loads(_read_private(receipt));data=_read_private(pdf)
                valid=(metadata==dict(key=key,pdf_sha256=hashlib.sha256(data).hexdigest()) and data.startswith(b'%PDF-'))
            except ContractError:raise
            except (ValueError,FileNotFoundError):valid=False
        if not valid:
            with tempfile.TemporaryDirectory(prefix='convert-',dir=directory) as temporary:
                tmp=Path(temporary);profile=tmp/'profile';(profile/'user').mkdir(parents=True)
                (profile/'user/registrymodifications.xcu').write_text(MACRO_CONFIG)
                output=tmp/'output';output.mkdir()
                cmd=_sandbox_prefix()+['--dir','/input','--ro-bind',str(Path(path).resolve()),'/input/source.'+kind,
                    '--bind',str(profile),'/profile','--bind',str(output),'/output',SOFFICE,
                    '-env:UserInstallation=file:///profile','--headless','--nologo','--nodefault',
                    '--nofirststartwizard','--norestore','--convert-to','pdf','--outdir','/output','/input/source.'+kind]
                try:r=subprocess.run(cmd,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=60)
                except subprocess.TimeoutExpired as exc:raise ContractError('office_conversion_timeout') from exc
                candidate=output/'source.pdf'
                if r.returncode or not candidate.is_file() or candidate.is_symlink():raise ContractError('office_conversion_failed')
                data=candidate.read_bytes()
                if not data.startswith(b'%PDF-') or len(data)>MAX_MEMBER:raise ContractError('office_conversion_invalid')
                with (directory/'converted.new').open('wb') as stream:os.fchmod(stream.fileno(),0o600);stream.write(data);stream.flush();os.fsync(stream.fileno())
                os.replace(directory/'converted.new',pdf)
                with (directory/'receipt.new').open('w') as stream:
                    os.fchmod(stream.fileno(),0o600);json.dump(dict(key=key,pdf_sha256=hashlib.sha256(data).hexdigest()),stream);stream.flush();os.fsync(stream.fileno())
                os.replace(directory/'receipt.new',receipt)
        os.utime(directory,None)
        yield pdf
    finally:os.close(fd)


def _clean_url(value):
    try:
        p=urlsplit(value)
        hostname=p.hostname or ''
        if p.port:hostname+=':'+str(p.port)
        return urlunsplit((p.scheme,hostname,p.path,'',''))
    except (ValueError,TypeError):return '[invalid URL]'


def har_page(path,cursor,reader):
    if cursor and cursor.get('mode')!='har':raise ContractError('reader_cursor_mode_changed')
    try:
        with Path(path).open('r',encoding='utf-8-sig') as stream:data=json.load(stream)
        entries=data['log']['entries']
        if not isinstance(entries,list):raise ValueError()
    except (ValueError,KeyError,TypeError) as exc:raise ContractError('har_schema_invalid') from exc
    index=reader._position(cursor,'index')
    if index>=max(1,len(entries)):raise ContractError('reader_cursor_invalid')
    if not entries:part=dict(locator='har:empty',text='',empty=True)
    else:
        entry=entries[index]
        if not isinstance(entry,dict):raise ContractError('har_schema_invalid')
        request=entry.get('request') or {};response=entry.get('response') or {};timings=entry.get('timings') or {}
        if not all(isinstance(x,dict) for x in (request,response,timings)):raise ContractError('har_schema_invalid')
        content=response.get('content') or {}
        if not isinstance(content,dict):raise ContractError('har_schema_invalid')
        safe=dict(startedDateTime=entry.get('startedDateTime'),time_ms=entry.get('time'),
            method=request.get('method'),url=_clean_url(request.get('url','')),status=response.get('status'),
            mime_type=content.get('mimeType'),body_size=response.get('bodySize'),content_size=content.get('size'),
            timings={k:v for k,v in timings.items() if k in ('blocked','dns','connect','send','wait','receive','ssl') and type(v) in (int,float)},sensitive_fields_omitted=True)
        # Never include headers, cookies, query values, request/response bodies,
        # server IPs, session identifiers or authorization fields in model input.
        part=dict(locator=f'har:entry:{index+1}',text=json.dumps(safe,ensure_ascii=False),
            limitations=['Authorization, cookies, query values and request/response bodies are omitted.'])
    return reader._page([part],dict(v=reader.READER,mode='har',index=index+1),index+1>=len(entries))


def _safe_member(name,directory=False):
    p=PurePosixPath(name);components=name.rstrip('/').split('/')
    if (not name or p.is_absolute() or '..' in p.parts or any(x in ('','.','..') for x in components)
        or '\\' in name or ':' in name or '\0' in name):raise ContractError('unsafe_archive_member')


def pin_derived_identity(path,cursor):
    timestamp=0
    if isinstance(cursor,dict) and cursor.get('mode')=='stream':
        parser=cursor.get('parser')
        if parser is not None:
            source=parser.get('source') if isinstance(parser,dict) else None
            if not isinstance(source,dict) or set(source)!={'size','mtime_ns'}:raise ContractError('reader_cursor_invalid')
            raw=source['mtime_ns']
            if (type(source['size']) is not int or source['size']!=Path(path).stat().st_size or not isinstance(raw,str) or not raw.isascii() or not raw.isdigit() or len(raw)>19 or int(raw)>2**63-1):raise ContractError('reader_cursor_invalid')
            timestamp=int(raw)
    os.utime(path,ns=(timestamp,timestamp))


def archive_page(row,path,cursor,reader,kind,depth):
    if depth>=MAX_DEPTH:raise ContractError('archive_depth_limit')
    if cursor and (cursor.get('mode')!='archive' or cursor.get('kind')!=kind):raise ContractError('reader_cursor_mode_changed')
    index=reader._position(cursor,'index');child_cursor=None if cursor is None else cursor.get('child')
    package=None
    try:
        if kind=='zip':
            import document_parser as core
            try:wrapper=core.Package(path)
            except core.ExtractionError as exc:raise ContractError(exc.code) from exc
            package=wrapper.z
            members=[i for i in package.infolist() if not i.is_dir()]
        else:
            activate_dependencies()
            try:import rarfile
            except ImportError as exc:raise ContractError('rar_dependency_missing') from exc
            try:package=rarfile.RarFile(path,errors='strict')
            except rarfile.PasswordRequired as exc:raise ContractError('encrypted_document') from exc
            except rarfile.Error as exc:raise ContractError('rar_archive_invalid') from exc
            if package.needs_password():raise ContractError('encrypted_document')
            members=[];names=set();total=0
            for item in package.infolist():
                _safe_member(item.filename,item.is_dir())
                if item.filename in names or item.is_symlink() or getattr(item,'file_redir',None):raise ContractError('unsafe_archive_member')
                names.add(item.filename)
                if item.needs_password():raise ContractError('encrypted_document')
                total+=item.file_size
                if item.file_size>MAX_MEMBER or len(names)>50000:raise ContractError('archive_expansion_limit')
                if item.is_file():members.append(item)
                elif not item.is_dir():raise ContractError('unsafe_archive_member')
        if not members:
            return reader._structural_page(reader._page([dict(locator=kind+':empty',text='',empty=True)],dict(v=reader.READER,mode='archive',kind=kind,index=1,child=None),True),cursor)
        if index>=len(members):raise ContractError('reader_cursor_invalid')
        member=members[index]
        with tempfile.TemporaryDirectory(prefix='ns-description-member-') as temporary:
            child=Path(temporary)/'member'
            if kind=='zip':
                with package.open(member) as source,child.open('wb') as target:
                    copied=0
                    while block:=source.read(1024*1024):
                        copied+=len(block)
                        if copied>member.file_size or copied>MAX_MEMBER:raise ContractError('archive_expansion_limit')
                        target.write(block)
                if copied!=member.file_size:raise ContractError('archive_member_size_mismatch')
            else:
                if not Path(SEVENZIP).is_file():raise ContractError('rar_dependency_missing')
                cmd=_sandbox_prefix()+['--dir','/input','--ro-bind',str(Path(path).resolve()),'/input/archive.rar',
                     SEVENZIP,'x','-so','-spd','-y','--','/input/archive.rar',member.filename]
                with child.open('wb') as target:
                    try:r=subprocess.run(cmd,stdin=subprocess.DEVNULL,stdout=target,stderr=subprocess.DEVNULL,timeout=45)
                    except subprocess.TimeoutExpired as exc:raise ContractError('rar_extraction_timeout') from exc
                if r.returncode or child.stat().st_size!=member.file_size:raise ContractError('rar_extraction_failed')
            child_row=dict(kind='document',file_name=member.filename,mime_type='',status='pending',method='')
            pin_derived_identity(child,child_cursor)
            evidence=reader.read_page(child_row,child,child_cursor,_archive_depth=depth+1)
            prefix=f'{kind}:member:{index}:{member.filename}'
            parts=[dict(p,locator=prefix+'/'+p['locator'],source_locator=prefix,
                archive_member_index=index,archive_member=member.filename) for p in evidence['parts']]
            done=evidence['done'] and index+1==len(members)
            state=dict(v=reader.READER,mode='archive',kind=kind,index=index+1 if evidence['done'] else index,
                       child=None if evidence['done'] else evidence['next_cursor'])
            return reader._inherit_structural(evidence,reader._page(parts,state,done,complete=evidence['source_complete'],
                image_url=evidence.get('image_url'),metadata=evidence.get('allow_metadata_only',False)),'archive',cursor)
    finally:
        if package is not None:package.close()


def office_converted_page(row,path,cursor,reader,kind,depth=0):
    """Native text plus rendered pages; embedded originals keep their own route."""
    if cursor and (cursor.get('mode')!='converted_office' or cursor.get('kind')!=kind):
        raise ContractError('office_conversion_requires_restart')
    if depth>=MAX_DEPTH:raise ContractError('embedded_depth_limit')
    phase='native' if cursor is None else cursor.get('phase')
    index=reader._position(cursor,'index');offset=reader._position(cursor,'offset')
    native=[];assets=[]
    if kind in ('docx','xlsx','pptx'):
        import document_parser as core
        try:package=core.Package(path)
        except core.ExtractionError as exc:raise ContractError(exc.code) from exc
        try:
            parsed=core.extract_file(path,name='source.'+kind)
            if parsed['status'] not in ('complete','needs_ocr'):
                raise ContractError(parsed.get('error_type') or 'office_reader_failed')
            native=[p for p in parsed['parts'] if not p.get('needs_ocr')]
            root={'docx':'word/','xlsx':'xl/','pptx':'ppt/'}[kind]
            assets=sorted(n for n in package.names if n.startswith((root+'media/',root+'embeddings/')) and not n.endswith('/'))
        finally:package.close()
    elif kind in ('odt','ods','odp','odg'):
        import document_parser as core
        import xml.etree.ElementTree as ET
        try:package=core.Package(path)
        except core.ExtractionError as exc:raise ContractError(exc.code) from exc
        try:
            if 'content.xml' not in package.names:raise ContractError('odf_content_missing')
            native_names=[n for n in ('content.xml','styles.xml','meta.xml','settings.xml','META-INF/manifest.xml') if n in package.names]
            for name in native_names:
                tree=package.read_xml(name)
                if name=='META-INF/manifest.xml' and any(e.tag.endswith('}encryption-data') for e in tree.iter()):
                    raise ContractError('encrypted_document')
                if name=='content.xml' and tree.tag!='{urn:oasis:names:tc:opendocument:xmlns:office:1.0}document-content':
                    raise ContractError('odf_content_invalid')
                native.append(dict(locator='odf:package:'+name,text=ET.tostring(tree,encoding='unicode'),needs_ocr=False))
            # All remaining packaged resources retain the same recursive route.
            # In particular Pictures and embedded objects cannot silently vanish
            # just because a converted PDF already showed a preview.
            assets=sorted(n for n in package.names if not n.endswith('/') and n not in set(native_names)|{'mimetype'})
        except core.ExtractionError as exc:raise ContractError(exc.code) from exc
        finally:package.close()
    elif kind in ('fodt','fods','fodp','fodg'):
        import document_parser as core
        import xml.etree.ElementTree as ET
        if Path(path).stat().st_size>MAX_MEMBER:raise ContractError('office_xml_size_limit')
        try:tree=core.xml(Path(path).read_bytes())
        except core.ExtractionError as exc:raise ContractError(exc.code) from exc
        if tree.tag!='{urn:oasis:names:tc:opendocument:xmlns:office:1.0}document':
            raise ContractError('odf_content_invalid')
        if any(e.tag.endswith('}binary-data') and (e.text or '').strip() for e in tree.iter()):
            raise ContractError('flat_odf_embedded_binary_requires_adapter')
        native=[dict(locator='odf:flat:source',text=ET.tostring(tree,encoding='unicode'),needs_ocr=False)]
    odf_kind=kind in ('odt','ods','odp','odg','fodt','fods','fodp','fodg')
    odf_native_complete=bool(cursor and cursor.get('odf_native_complete') is True)
    if phase=='native_tail':
        # Old converted-ODF cursors had only PDF evidence. Preserve their exact
        # remaining PDF cursor, then add new native/resource coverage afterwards.
        if not odf_kind or not native or index>=len(native):raise ContractError('reader_cursor_invalid')
        parts,(n,o)=reader._text_parts_page(native,index,offset,empty_xlsx=kind=='xlsx')
        finished=n==len(native)
        state=dict(v=reader.READER,mode='converted_office',kind=kind,
            phase='assets' if finished else 'native_tail',index=0 if finished else n,
            offset=o,child=None,odf_native_complete=finished)
        return reader._page([dict(part,source_route='native_office') for part in parts],state,finished and not assets)
    if phase=='native':
        if native:
            if index>=len(native):raise ContractError('reader_cursor_invalid')
            if kind=='xlsx':
                import material_description_text_batch as text_batch
                native=text_batch.audit_empty_xlsx(path,native,index,core)
            parts,(n,o)=reader._text_parts_page(native,index,offset,empty_xlsx=kind=='xlsx')
            state=dict(v=reader.READER,mode='converted_office',kind=kind,
                phase='native' if n<len(native) else 'pdf',index=n if n<len(native) else 0,offset=o,child=None)
            if odf_kind:state['odf_native_complete']=n==len(native)
            return reader._structural_page(reader._page([dict(part,source_route='native_office') for part in parts],state,False),cursor)
        phase='pdf'
    if phase=='pdf':
        with converted_pdf(path,kind) as converted:
            evidence=reader._pdf_page(converted,None if cursor is None or cursor.get('phase')=='native' else cursor.get('child'))
        parts=[dict(p,locator='office:rendered/'+p['locator'],source_route='rendered_office',
            office_format=kind,macros_executed=False,external_links_fetched=False) for p in evidence['parts']]
        has_assets=bool(assets)
        native_pending=odf_kind and not odf_native_complete
        state=dict(v=reader.READER,mode='converted_office',kind=kind,
            phase=('native_tail' if native_pending else 'assets') if evidence['done'] else 'pdf',index=0,offset=0,
            child=None if evidence['done'] else evidence['next_cursor'])
        if odf_kind:state['odf_native_complete']=odf_native_complete
        return reader._inherit_structural(evidence,reader._page(parts,state,evidence['done'] and not has_assets and not native_pending,image_url=evidence.get('image_url')),'office_pdf',cursor)
    if phase=='assets':
        if odf_kind and not odf_native_complete:raise ContractError('reader_cursor_invalid')
        if not 0<=index<len(assets):raise ContractError('reader_cursor_invalid')
        name=assets[index]
        with zipfile.ZipFile(path) as package,tempfile.TemporaryDirectory(prefix='ns-office-asset-') as tmp:
            child=Path(tmp)/'asset';child.write_bytes(package.read(name))
            pin_derived_identity(child,cursor.get('child'))
            item=dict(kind='document',file_name=Path(name).name,mime_type='',status='pending',method='')
            evidence=reader.read_page(item,child,cursor.get('child'),_archive_depth=depth+1)
        prefix='office:asset:'+name
        parts=[dict(p,locator=prefix+'/'+p['locator'],source_locator=prefix,package_part=name) for p in evidence['parts']]
        state=dict(v=reader.READER,mode='converted_office',kind=kind,phase='assets',
            index=index+1 if evidence['done'] else index,offset=0,
            child=None if evidence['done'] else evidence['next_cursor'])
        if odf_kind:state['odf_native_complete']=True
        return reader._inherit_structural(evidence,reader._page(parts,state,evidence['done'] and index+1==len(assets),
            complete=evidence['source_complete'],image_url=evidence.get('image_url'),metadata=evidence.get('allow_metadata_only',False)),'office_asset',cursor)
    raise ContractError('reader_cursor_invalid')




def sniff_ooxml(path):
    """Identify an extensionless OOXML package from manifest and actual main XML."""
    import document_parser as core
    types={
        'application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml':('docx','word/document.xml','{'+core.NS['w']+'}document'),
        'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml':('xlsx','xl/workbook.xml','{'+core.NS['s']+'}workbook'),
        'application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml':('pptx','ppt/presentation.xml','{'+core.NS['p']+'}presentation')}
    try:
        package=core.Package(path)
        try:
            if '[Content_Types].xml' not in package.names:return None
            manifest=package.read_xml('[Content_Types].xml')
            namespace='{http://schemas.openxmlformats.org/package/2006/content-types}'
            if manifest.tag!=namespace+'Types':return None
            detected=set()
            for entry in manifest:
                if entry.tag!=namespace+'Override':continue
                candidate=types.get(entry.get('ContentType'))
                if candidate is None:continue
                kind,main,tag=candidate
                if entry.get('PartName')!='/'+main or main not in package.names:
                    raise ContractError('office_manifest_main_missing')
                if package.read_xml(main).tag!=tag:raise ContractError('office_manifest_main_invalid')
                detected.add(kind)
            if len(detected)>1:raise ContractError('office_manifest_ambiguous')
            return next(iter(detected),None)
        finally:package.close()
    except ContractError:raise
    except core.ExtractionError as exc:raise ContractError(exc.code) from exc
    except (zipfile.BadZipFile,ValueError,KeyError,SyntaxError) as exc:raise ContractError('office_manifest_invalid') from exc


def vcard_page(path,cursor,reader):
    """Unfold UTF-8 vCard lines without interpreting encoded property values."""
    if cursor and cursor.get('mode')!='vcard':raise ContractError('reader_cursor_mode_changed')
    if Path(path).stat().st_size>MAX_MEMBER:raise ContractError('vcard_size_limit')
    with tempfile.TemporaryDirectory(prefix='ns-vcard-') as tmp:
        unfolded=Path(tmp)/'source.txt'
        inside=False;cards=0;pending=None
        def emit(line,target):
            nonlocal inside,cards
            upper=line.upper()
            if upper=='BEGIN:VCARD':
                if inside:raise ContractError('vcard_schema_invalid')
                inside=True
            elif upper=='END:VCARD':
                if not inside:raise ContractError('vcard_schema_invalid')
                inside=False;cards+=1
            elif line and not inside:raise ContractError('vcard_schema_invalid')
            target.write(line+'\n')
        try:
            with Path(path).open('r',encoding='utf-8-sig',newline=None) as source,unfolded.open('w',encoding='utf-8',newline='\n') as target:
                for physical in source:
                    line=physical.rstrip('\r\n')
                    if line.startswith((' ','\t')):
                        if pending is None:raise ContractError('vcard_schema_invalid')
                        pending+=line[1:]
                    else:
                        if pending is not None:emit(pending,target)
                        pending=line
                if pending is not None:emit(pending,target)
            if inside or not cards:raise ContractError('vcard_schema_invalid')
        except UnicodeError as exc:raise ContractError('vcard_encoding_invalid') from exc
        # A deterministic derived identity allows existing streaming text cursors
        # to resume after this disposable view is recreated on another process.
        os.utime(unfolded,ns=(0,0))
        row=dict(kind='document',file_name='source.txt',mime_type='text/plain',status='pending',method='')
        evidence=reader.read_page(row,unfolded,None if cursor is None else cursor.get('child'))
        parts=[dict(part,locator='vcard:unfolded/'+part['locator'],source_route='vcard_unfolded_text',
                    limitations=['Encoded property values are preserved verbatim; no decoding or contact import is claimed.'])
               for part in evidence['parts']]
        return reader._page(parts,dict(v=reader.READER,mode='vcard',child=evidence['next_cursor']),evidence['done'])


# These are read as source text, never imported, executed, or rendered. Native
# CSV/JSON/HTML/CSS routes retain their existing locators and cursor identities.
TEXT_SOURCE_SUFFIXES=frozenset((
    '.py','.pyw','.pyi','.js','.jsx','.ts','.tsx','.cjs','.mjs',
    '.sh','.bash','.zsh','.fish','.ps1','.psm1','.cmd','.bat',
    '.c','.h','.cc','.cpp','.cxx','.hpp','.hxx','.cs','.java','.kt','.kts',
    '.go','.rs','.rb','.php','.phtml','.pl','.pm','.lua','.r','.swift',
    '.pas','.pp','.dpr','.lpr','.sql','.graphql','.proto','.vue','.svelte',
    '.htm','.xhtml','.scss','.sass','.less','.xml','.xsd','.xsl','.xslt',
    '.yaml','.yml','.toml','.ini','.cfg','.conf','.properties','.env',
    '.rst','.tex','.bib','.adoc','.asciidoc','.log','.diff','.patch',
    '.md5','.sha1','.sha256','.sha512','.rus','.tap',
))
TEXT_SOURCE_NAMES=frozenset(('dockerfile','containerfile','makefile','gnumakefile',
    'cmakelists.txt','requirements.txt','pipfile','gemfile','rakefile',
    '.gitignore','.gitattributes','.editorconfig','.dockerignore','.env'))


def text_source_name(name):
    name=PurePosixPath(str(name or '').replace('\\','/')).name.lower()
    return name in TEXT_SOURCE_NAMES or PurePosixPath(name).suffix in TEXT_SOURCE_SUFFIXES


def inferred_text(path):
    """Sniff only; the existing streaming text reader validates every later byte."""
    with Path(path).open('rb') as stream:data=stream.read(4096)
    if data.startswith((b'\xff\xfe',b'\xfe\xff')):return True
    try:text=data.decode('utf-8-sig')
    except UnicodeDecodeError as exc:
        if exc.reason=='unexpected end of data':
            try:text=data[:exc.start].decode('utf-8-sig')
            except UnicodeDecodeError:return False
        else:return False
    return bool(text or data==b'\xef\xbb\xbf') and all(ord(c)>=32 or c in '\r\n\t' for c in text)
