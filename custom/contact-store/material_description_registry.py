"""Format routing and metadata-only diagnostics for broker-authorized originals.

No arbitrary path RPC is exposed here. Detection never executes input files and
does not turn unknown content into a successful description.
"""
from __future__ import annotations
import codecs
import hashlib
import json
import os
from pathlib import Path
import stat
import tarfile
import zipfile
from material_description_contract import ContractError

VERSION = 'format-diagnostics-v1'
MAX_DIAGNOSTIC_BYTES = 16 * 1024 * 1024
MAX_DIAGNOSTIC_MEMBERS = 256
TEXT_EXTRA_SUFFIXES = frozenset((
 '.asm','.s','.S','.f','.for','.f90','.f95','.f03','.f08','.vb','.vbs',
 '.bas','.dart','.scala','.sc','.clj','.cljs','.cljc','.edn','.ex','.exs',
 '.erl','.hrl','.hs','.lhs','.ml','.mli','.lisp','.lsp','.cl','.scm',
 '.rkt','.jl','.m','.mm','.matlab','.groovy','.gvy','.gradle','.cmake',
 '.nix','.tf','.tfvars','.hcl','.dockerfile','.service','.timer','.socket',
 '.desktop','.reg','.inf','.cnf','.config','.prefs','.settings','.editorconfig',
 '.lock','.po','.pot','.strings','.resx','.rc','.manifest','.xlf','.xliff',
 '.dtd','.wsdl','.xaml','.plist','.opf','.ncx','.fb2','.asc','.pem','.crt',
 '.cer','.pub','.ics','.ical','.icalendar','.nfo','.readme','.text',
 '.jsonl','.ndjson','.ndj','.ndyaml','.map','.ipynb','.qmd','.rmd',
 '.psd1','.ps1xml','.nuspec','.csproj','.vbproj','.fsproj','.sln',
 '.gitmodules','.gitattributes','.gitignore','.npmrc','.yarnrc',
))
TEXT_EXTRA_NAMES = frozenset(('license','licence','copying','notice','readme',
 'authors','changelog','changes','todo','procfile','vagrantfile','brewfile'))
ARCHIVE_SUFFIXES = {
 '.7z':'7z','.tar':'tar','.tgz':'tar_gz','.tbz':'tar_bz2','.tbz2':'tar_bz2',
 '.txz':'tar_xz','.gz':'gzip','.bz2':'bzip2','.xz':'xz',
}
OFFICE_ALIASES = {
 '.ott':'odt','.ots':'ods','.otp':'odp','.odg':'odg','.otg':'odg',
 '.fodt':'fodt','.fods':'fods','.fodp':'fodp','.fodg':'fodg',
 '.dot':'doc','.xlt':'xls','.pps':'ppt',
}
KNOWN_BINARY_SUFFIXES = frozenset(('.db','.sqlite','.sqlite3','.mdb','.accdb',
 '.dbf','.parquet','.arrow','.feather','.orc','.h5','.hdf5','.mat','.npy','.npz',
 '.psd','.ai','.dwg','.dxf','.blend','.stl','.step','.stp','.obj','.dmg','.iso',
 '.cab','.msi','.p12','.pfx','.ttf','.otf','.woff','.woff2','.class','.jar'))
CHECKED_SIGNATURES = (
 'pdf','png','jpeg','gif','bmp','tiff','webp','ico','heif_avif',
 'pe_elf','ole_cfb','rtf','zip','rar','7z','tar','gzip','bzip2','xz',
 'sqlite','delphi_tpf0','parquet','hdf5','numpy','ole_compound',
 'font','psd','postscript','cab','iso9660','utf8','utf16'
)


def _plain_text(data):
    if not data:
        return True
    try:
        if data.startswith((b'\xff\xfe', b'\xfe\xff')):
            text = data.decode('utf-16')
        else:
            text = data.decode('utf-8-sig')
    except UnicodeError:
        return False
    return all(ord(c) >= 32 or c in '\t\r\n\f' for c in text)


def _sample_text(data):
    if data.startswith((b'\xff\xfe', b'\xfe\xff')):
        return True
    try:
        text = data.decode('utf-8-sig')
    except UnicodeDecodeError as exc:
        if exc.reason != 'unexpected end of data':
            return False
        try:
            text = data[:exc.start].decode('utf-8-sig')
        except UnicodeError:
            return False
    return bool(text) and all(ord(c) >= 32 or c in '\t\r\n\f' for c in text)


def _zip_kind(path):
    # Names/mimetype only; core.Package still performs full validation on reading.
    try:
        with zipfile.ZipFile(path) as package:
            names = set(package.namelist())
            if 'mimetype' in names:
                info = package.getinfo('mimetype')
                if info.file_size <= 256 and not info.flag_bits & 1:
                    value = package.read(info).strip()
                    mapping = {
                        b'application/epub+zip':'epub',
                        b'application/vnd.oasis.opendocument.text':'odt',
                        b'application/vnd.oasis.opendocument.spreadsheet':'ods',
                        b'application/vnd.oasis.opendocument.presentation':'odp',
                        b'application/vnd.oasis.opendocument.graphics':'odg',
                    }
                    if value in mapping:
                        return mapping[value]
            if '[Content_Types].xml' in names:
                for marker, kind in (('word/document.xml','docx'),
                                     ('xl/workbook.xml','xlsx'),
                                     ('ppt/presentation.xml','pptx')):
                    if marker in names:
                        return kind
    except (OSError, zipfile.BadZipFile, RuntimeError):
        return 'zip_invalid'
    return 'zip'


def identify(path, name='', mime=''):
    """Return a route backed by bytes; an extension is only a fallback hint."""
    path = Path(path)
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ContractError('source_not_regular_file')
        with path.open('rb') as stream:
            header = stream.read(4096)
            if info.st_size >= 32774:
                stream.seek(32769)
                iso = stream.read(5)
            else:
                iso = b''
    except OSError as exc:
        raise ContractError('source_unreadable') from exc
    suffix = Path(name or '').suffix.lower()
    result = dict(detected_format=None, family='binary', reader_supported=False,
                  classification='opaque_binary', basis='no_known_signature')
    def known(kind, family, supported=True, basis='signature'):
        return dict(detected_format=kind, family=family, reader_supported=supported,
                    classification='supported' if supported else 'known_requires_adapter',
                    basis=basis)
    if header.startswith(b'%PDF-'): return known('pdf','document')
    if header.startswith(b'\x89PNG\r\n\x1a\n'): return known('png','image')
    if header.startswith(b'\xff\xd8\xff'): return known('jpeg','image')
    if header.startswith((b'GIF87a',b'GIF89a')): return known('gif','image')
    if header.startswith(b'BM'): return known('bmp','image')
    if header.startswith((b'II*\0',b'MM\0*')): return known('tiff','image')
    if header.startswith(b'\0\0\1\0'): return known('ico','image')
    if header[:4] == b'RIFF' and header[8:12] == b'WEBP': return known('webp','image')
    if len(header) >= 12 and header[4:8] == b'ftyp':
        if header[8:12] in (b'heic',b'heix',b'hevc',b'hevx',b'heim',b'heis',b'mif1',b'msf1',b'avif',b'avis'):
            return known('heif_avif','image')
        return known('iso_bmff','audiovisual',False)
    if header.startswith(b'MZ'): return known('pe','executable')
    if header.startswith(b'\x7fELF'): return known('elf','executable')
    if header.startswith(b'\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1'):
        return known(OFFICE_ALIASES.get(suffix,suffix[1:]) if suffix in ('.doc','.xls','.ppt','.dot','.xlt','.pps') else 'ole_cfb',
                     'office', suffix in ('.doc','.xls','.ppt','.dot','.xlt','.pps'))
    if header.lstrip().startswith(b'{\\rtf'): return known('rtf','office')
    if header.startswith((b'PK\x03\x04',b'PK\x05\x06',b'PK\x07\x08')):
        kind = _zip_kind(path)
        if kind in ('docx','xlsx','pptx','odt','ods','odp','odg'):
            return known(kind,'office')
        return known(kind,'archive',kind != 'zip_invalid')
    if header.startswith((b'Rar!\x1a\x07\0',b'Rar!\x1a\x07\x01\0')): return known('rar','archive')
    if header.startswith(b'7z\xbc\xaf\x27\x1c'): return known('7z','archive')
    if header[257:262] == b'ustar': return known('tar','archive')
    if suffix=='.tar':
        try:
            if tarfile.is_tarfile(path):return known('tar','archive',basis='validated_tar_header')
        except (OSError,tarfile.TarError):pass
    if header.startswith(b'\x1f\x8b'): return known('gzip','archive')
    if header.startswith(b'BZh'): return known('bzip2','archive')
    if header.startswith(b'\xfd7zXZ\0'): return known('xz','archive')
    if header.startswith(b'SQLite format 3\0'): return dict(known('sqlite3','database'),support_level='scalar_tables_and_schema_blob_metadata_limited')
    if header.startswith(b'TPF0'): return dict(known('delphi_tpf0','configuration'),support_level='limited_metadata')
    if header.startswith(b'ITSF'): return dict(known('chm','document'),support_level='content_resources_and_index_metadata')
    if header.startswith(b'PAR1'): return known('parquet','table',False)
    if header.startswith(b'\x89HDF\r\n\x1a\n'): return known('hdf5','scientific',False)
    if header.startswith(b'\x93NUMPY'): return known('numpy','scientific',False)
    if header.startswith(b'8BPS'): return known('psd','image',False)
    if header.startswith(b'%!PS'): return known('postscript','document',False)
    if header.startswith(b'MSCF'): return known('cab','archive',False)
    if header.startswith((b'\x00\x01\x00\x00',b'OTTO',b'wOFF',b'wOF2')): return known('font','font',False)
    if iso == b'CD001': return known('iso9660','archive',False)
    # Internet mail is parsed as a MIME container; attachments keep own readers.
    if suffix=='.mbox' or (mime or '').split(';',1)[0]=='application/mbox':
        return known('mbox','mail',False,basis='declared_type')
    if suffix in ('.eml','.mime','.mht','.mhtml') or (mime or '').split(';',1)[0]=='message/rfc822':
        if b':' in header.partition(b'\n')[0] or header.startswith(b'From '):
            return known('email','mail',basis='extension_and_header')
        return known('email_invalid','mail',False,basis='extension')
    if suffix in ('.svg','.svgz'):
        return dict(known('svg','image',basis='extension'),support_level='static_self_contained_vector_only')
    if suffix in OFFICE_ALIASES:
        return known(OFFICE_ALIASES[suffix],'office',basis='extension')
    if suffix in KNOWN_BINARY_SUFFIXES:
        # A readable XML/source format with one of these names may still be text.
        if _sample_text(header):
            return known('text','text',basis='validated_text_sample')
        return known(suffix[1:],'binary',False,basis='extension')
    import material_description_formats as formats
    if _sample_text(header) or (not header and (formats.text_source_name(name) or suffix in TEXT_EXTRA_SUFFIXES or suffix in ('.txt','.md','.csv','.tsv','.json','.xml','.srt','.vtt','.html','.css') or Path(name or '').name.lower() in TEXT_EXTRA_NAMES)):
        return known('text','text',basis='validated_text_sample')
    # Many 8-bit encodings look like binary to UTF-8. Do not exclude high-byte
    # prose merely because its encoding adapter is not established.
    if header and b'\0' not in header and sum(b < 32 and b not in (9,10,12,13) for b in header) / len(header) < 0.01:
        return dict(detected_format='text_encoding_unknown',family='text',
                    reader_supported=False,classification='text_requires_encoding',
                    basis='printable_byte_distribution')
    if suffix not in ('','.bin') or (mime or '').split(';',1)[0] not in ('','application/octet-stream'):
        return known(suffix[1:] or 'unknown','binary',False,basis='declared_type')
    return result


def diagnose(row, path, cursor=None, *, _depth=0):
    """Metadata only; whole-file hash plus a bounded complete binary inspection.

    Unknown >16 MiB sources require another diagnostic pass and are never marked
    eligible for exclusion on a prefix sample alone.
    """
    path = Path(path)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ContractError('source_not_regular_file')
    before = (info.st_size, info.st_mtime_ns, info.st_ino, info.st_dev)
    route = identify(path, row.get('file_name',''), row.get('mime_type',''))
    sha = hashlib.sha256()
    header = bytearray()
    inspected = bytearray()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):
            sha.update(block)
            if len(header) < 4096: header.extend(block[:4096-len(header)])
            if len(inspected) < MAX_DIAGNOSTIC_BYTES:
                inspected.extend(block[:MAX_DIAGNOSTIC_BYTES-len(inspected)])
    after_info = path.stat()
    after = (after_info.st_size,after_info.st_mtime_ns,after_info.st_ino,after_info.st_dev)
    if before != after:
        raise ContractError('source_changed')
    complete = info.st_size <= MAX_DIAGNOSTIC_BYTES
    if route['classification'] == 'opaque_binary' and complete and _plain_text(bytes(inspected)):
        route = dict(detected_format='text',family='text',reader_supported=True,
                     classification='supported',basis='validated_full_text')
    result = dict(version=VERSION, **route, source_sha256=sha.hexdigest(),
                  size_bytes=info.st_size,header_sha256=hashlib.sha256(header).hexdigest(),
                  diagnostics_complete=complete,signatures_checked=list(CHECKED_SIGNATURES),
                  scope='standalone',reason=('format_not_identified_after_signature_and_text_checks'
                    if route['classification']=='opaque_binary' else route['classification']),
                  content_interpreted=False,executed=False)
    if route['family'] == 'archive':
        result['diagnostics_complete'] = False
        result['reason'] = 'archive_requires_member_coverage'
        if route['detected_format'] in ('zip','epub','zip_invalid'):
            try:
                with zipfile.ZipFile(path) as package:
                    members = [i for i in package.infolist() if not i.is_dir()]
                    result['member_count'] = len(members)
                    result['members'] = [dict(index=i,name=m.filename,size_bytes=m.file_size,
                        encrypted=bool(m.flag_bits & 1),crc32=f'{m.CRC:08x}')
                        for i,m in enumerate(members[:MAX_DIAGNOSTIC_MEMBERS])]
                    result['member_listing_complete'] = len(members) <= MAX_DIAGNOSTIC_MEMBERS
            except (OSError,zipfile.BadZipFile):
                result['reason'] = 'archive_invalid'
    if route['family']=='archive' and route['detected_format'] in ('zip','epub','rar'):
        result.update(_archive_diagnostic(row,path,cursor,route['detected_format'],_depth))
    return result


def format_matrix():
    """Declarative scope, not a claim that every adapter passed live acceptance."""
    return {
      'version':VERSION,
      'supported_families':{
        'text':'UTF-8/UTF-16 text, source/config/XML/JSON/HTML/CSV/TSV/Markdown/subtitles',
        'office':'DOCX/XLSX/PPTX and isolated LibreOffice DOC/XLS/PPT/RTF/ODT/ODS/ODP/ODG/templates/flat ODF',
        'images':'PNG/JPEG/GIF/BMP/TIFF/WEBP/ICO; HEIF/AVIF via pinned dependency',
        'pdf':'Text and rendered vector/raster evidence with native embedded images',
        'svg':'Static self-contained vector subset rendered in isolation; embedded/external images and active content rejected',
        'archives':'ZIP/RAR/7z/TAR/GZIP/BZIP2/XZ; EPUB resource enumeration with same per-member readers',
        'mail':'EML/MIME/MHTML MIME text and recursively read embedded attachments',
        'sqlite':'Schema and scalar rows; binary BLOB content explicitly remains incomplete',
        'special':'HAR sanitized metadata, vCard unfolded text, ICS preserved source; Delphi/FPC TPF0 signature-only metadata',
        'executable':'Verified PE/ELF headers only; no execution'},
      'identified_requires_adapter':['Parquet','HDF5','NumPy',
                                    'PSD','PostScript','CAB','ISO9660','fonts','MBOX','unknown OLE'],
      'unknown_binary':'Diagnostic outcome only; exclusion requires separate authorized policy',
      'limits':['Archive member/resource budgets are explicit errors, never silent omissions',
                'Missing dependencies, encryption, corruption and unreadable sources are not empty content',
                'Format family coverage is not proof of semantic completeness of every format variant']}


def delphi_metadata(path):
    """Recognize only the documented TPF0 signature; not the whole object stream.

    Primary reference: Free Pascal RTL TBinaryObjectReader.ReadSignature.
    https://www.freepascal.org/docs-html/rtl/classes/tbinaryobjectreader.readsignature.html
    """
    path=Path(path)
    with path.open('rb') as source:header=source.read(4)
    if header!=b'TPF0' or path.stat().st_size<=4:
        raise ContractError('delphi_component_signature_invalid')
    return dict(format='Delphi/FPC binary component stream',signature='TPF0',
        size_bytes=path.stat().st_size,inspection='signature_only',
        interpretation='metadata_only',format_signature_verified=True,
        object_structure_validated=False,content_read=False,executed=False,
        purpose='not_established',
        limitations=['Property values, class names, settings and application purpose are not interpreted.'])


def validate_svg(path):
    """Static self-contained vector SVG; referenced/embedded raster needs adapter."""
    import document_parser as core
    if Path(path).stat().st_size>16*1024*1024:
        raise ContractError('svg_size_limit')
    try:root=core.xml(Path(path).read_bytes())
    except core.ExtractionError as exc:raise ContractError(exc.code) from exc
    if root.tag not in ('{http://www.w3.org/2000/svg}svg','svg'):
        raise ContractError('svg_root_invalid')
    for item in root.iter():
        tag=item.tag.rsplit('}',1)[-1] if isinstance(item.tag,str) else ''
        if tag in ('script','foreignObject','animate','animateMotion','animateTransform','set','mpath'):
            raise ContractError('svg_active_content_requires_adapter')
        if tag=='image':
            raise ContractError('svg_embedded_image_requires_adapter')
        for key,value in item.attrib.items():
            if key.rsplit('}',1)[-1] in ('href','src') and value and not value.startswith('#'):
                raise ContractError('svg_external_resource_unavailable')
            if 'url(' in value.lower() or '@import' in value.lower() or (key.rsplit('}',1)[-1]=='style' and chr(92) in value):
                raise ContractError('svg_external_resource_unavailable')
            if key.rsplit('}',1)[-1].lower().startswith('on'):
                raise ContractError('svg_active_content_requires_adapter')
        if tag=='style':
            text=''.join(item.itertext()).lower()
            if '@import' in text or 'url(' in text:
                raise ContractError('svg_external_resource_unavailable')
    return True


def _archive_diagnostic(row,path,cursor,kind,depth):
    """Identify only the current element; listing never claims content coverage."""
    import tempfile
    import material_description_formats as formats
    if depth>=formats.MAX_DEPTH:
        return dict(reason='archive_depth_limit',diagnostics_complete=False,member_listing_complete=False)
    index=0 if cursor is None else cursor.get('index',0)
    if type(index) is not int or index<0:
        raise ContractError('reader_cursor_invalid')
    if kind not in ('zip','epub','rar'):
        return dict(reason='archive_member_diagnostics_adapter_pending',
                    member_listing_complete=False,diagnostics_complete=False)
    package=None
    try:
        if kind in ('zip','epub'):
            import document_parser as core
            try:wrapper=core.Package(path)
            except core.ExtractionError as exc:raise ContractError(exc.code) from exc
            package=wrapper.z
            members=[m for m in package.infolist() if not m.is_dir()]
        else:
            formats.activate_dependencies()
            try:import rarfile
            except ImportError as exc:raise ContractError('rar_dependency_missing') from exc
            try:package=rarfile.RarFile(path,errors='strict')
            except rarfile.Error as exc:raise ContractError('rar_archive_invalid') from exc
            if package.needs_password():raise ContractError('encrypted_document')
            members=[];seen=set()
            for m in package.infolist():
                formats._safe_member(m.filename,m.is_dir())
                if m.filename in seen or m.is_symlink() or getattr(m,'file_redir',None):
                    raise ContractError('unsafe_archive_member')
                seen.add(m.filename)
                if m.needs_password():raise ContractError('encrypted_document')
                if m.is_file():members.append(m)
                elif not m.is_dir():raise ContractError('unsafe_archive_member')
        if len(members)>50000:raise ContractError('archive_expansion_limit')
        listing=[dict(index=i,name=m.filename,size_bytes=m.file_size) for i,m in enumerate(members[:MAX_DIAGNOSTIC_MEMBERS])]
        out=dict(member_count=len(members),members=listing,
                 member_listing_complete=len(members)<=MAX_DIAGNOSTIC_MEMBERS,
                 diagnosed_member_index=index,diagnostics_complete=False)
        if not members:
            out.update(reason='confirmed_empty_archive',diagnostics_complete=True)
            return out
        if index>=len(members):raise ContractError('reader_cursor_invalid')
        member=members[index]
        if member.file_size>formats.MAX_MEMBER:raise ContractError('archive_expansion_limit')
        with tempfile.TemporaryDirectory(prefix='ns-format-member-diagnostic-') as tmp:
            child=Path(tmp)/'member'
            if kind in ('zip','epub'):
                from material_description_containers import _copy_bounded
                with package.open(member) as source:_copy_bounded(source,child,member.file_size)
            else:
                import subprocess
                cmd=formats._sandbox_prefix()+['--dir','/input','--ro-bind',str(Path(path).resolve()),'/input/archive.rar',
                    formats.SEVENZIP,'x','-so','-spd','-y','--','/input/archive.rar',member.filename]
                with child.open('xb') as target:
                    try:run=subprocess.run(cmd,stdin=subprocess.DEVNULL,stdout=target,stderr=subprocess.DEVNULL,timeout=45)
                    except subprocess.TimeoutExpired as exc:raise ContractError('rar_extraction_timeout') from exc
                if run.returncode or child.stat().st_size!=member.file_size:
                    raise ContractError('rar_extraction_failed')
            child_row=dict(kind='document',file_name=member.filename,mime_type='',status='pending',method='')
            child_result=diagnose(child_row,child,None,_depth=depth+1)
            child_result['scope']='archive_member'
            # Avoid a recursively exploding diagnostic inventory; one addressed
            # child route is sufficient to select the next reader repair.
            child_result.pop('members',None)
            out['current_member']=child_result
            out['current_member_name']=member.filename
            out['reason']='current_member_'+child_result['classification']
        return out
    finally:
        if package is not None:package.close()


def safe_summary(report):
    """Metadata output suitable for installer receipts; no names/header bytes."""
    keys=('version','source_sha256','size_bytes','header_sha256','detected_format','family',
          'reader_supported','classification','basis','support_level','diagnostics_complete',
          'scope','reason','content_interpreted','executed','signatures_checked','member_count',
          'member_listing_complete','diagnosed_member_index')
    result={k:report[k] for k in keys if k in report}
    if 'current_member' in report:
        result['current_member']=safe_summary(report['current_member'])
    if 'current_member_name' in report:
        result['current_member_name_sha256']=hashlib.sha256(report['current_member_name'].encode()).hexdigest()
    return result


def runtime_capabilities():
    """Readiness only; no source read and no paid/model request."""
    import importlib.util
    import material_description_formats as formats
    dependencies=formats.dependency_readiness()
    return dict(version=VERSION,dependencies=dependencies,
        python_modules={name:importlib.util.find_spec(name) is not None
                        for name in ('PIL','fitz','rarfile')},
        xml_parser='document_parser.NoDoctype',
        new_external_dependencies=[],
        archive_adapters=['zip','rar','7z','tar','gzip','bzip2','xz'],
        container_adapters=['email','epub'],
        diagnostic_entrypoint='material_description_reader.diagnose_isolated',
        pure_binary_policy='classification_is_not_exclusion')
