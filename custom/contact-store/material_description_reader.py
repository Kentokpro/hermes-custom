"""Bounded, deterministic evidence from an already authorized retained original.

This is an INTERNAL adapter. The broker supplies the verified source row and
path; no public request can choose a local path. Run in the existing isolated
document-parser environment. No source text or image is written to PostgreSQL.
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import os
import math
import zipfile

from material_description_contract import ContractError,canonical

READER = 'attachment-reader-v1'
TEXT_CHARS = 64000
PAGE_CHARS = 80000
TILE = 512
OVERLAP = 32
MAX_EVIDENCE_BYTES = 4*1024*1024
MAX_NATIVE_IMAGE_BYTES = 2*1024*1024  # one request budget, never a source-file limit
PDF_DPI = 144  # Explicit vector-page rendering resolution, never image downscaling.


def _page(parts,cursor,done,*,complete=True,image_url=None,metadata=False):
    if not parts:
        raise ContractError('reader_empty_evidence')
    import material_description_text_batch as text_batch
    cursor=text_batch.mark_cursor(cursor)
    page={'parts':parts,'coverage':[p['locator'] for p in parts],
          'next_cursor':cursor,'done':done,'source_complete':complete,
          'allow_metadata_only':metadata,'stage':'describe'}
    if image_url is not None:
        page['image_url']=image_url
    if len(canonical(page).encode())>MAX_EVIDENCE_BYTES:
        raise ContractError('reader_page_too_large')
    page['input_sha256']=hashlib.sha256(canonical(page).encode()).hexdigest()
    return page


def _structural_page(page,cursor):
    # Only parser-owned leaf evidence may acquire this proof. It is intentionally
    # outside input_sha256 so previously saved attempts/receipts keep their hash.
    from material_description_structural import attach_reader_proof
    return attach_reader_proof(page,cursor)


def _inherit_structural(child,page,route,cursor):
    from material_description_structural import inherit_reader_proof
    return inherit_reader_proof(child,page,route,cursor)


def _metadata(path):
    """Recognize PE/ELF structure, never infer application purpose or execute."""
    with Path(path).open('rb') as stream:
        header=stream.read(64)
        size=Path(path).stat().st_size
        if header.startswith(b'MZ') and len(header)==64:
            offset=struct.unpack_from('<I',header,60)[0]
            if offset<64 or offset+24>size:
                raise ContractError('invalid_executable_header')
            stream.seek(offset)
            pe=stream.read(24)
            if not pe.startswith(b'PE\0\0'):
                raise ContractError('unconfirmed_executable_format')
            machine,sections=struct.unpack_from('<HH',pe,4)
            optional=struct.unpack_from('<H',pe,20)[0]
            if sections==0 or offset+24+optional+40*sections>size:
                raise ContractError('invalid_executable_sections')
            return dict(format='PE',machine_code=machine,section_count=sections,
                        size_bytes=size,executed=False,inspection='headers_only',
                        purpose='not_established',content_read=False)
        if header.startswith(b'\x7fELF'):
            if len(header)<52 or header[4] not in (1,2) or header[5] not in (1,2) or header[6]!=1:
                raise ContractError('invalid_executable_header')
            endian='<' if header[5]==1 else '>'
            object_type,machine=struct.unpack_from(endian+'HH',header,16)
            return dict(format='ELF',bits=32 if header[4]==1 else 64,
                        object_type=object_type,machine_code=machine,size_bytes=size,
                        executed=False,inspection='headers_only',purpose='not_established',content_read=False)
    return None


def _image(path,cursor):
    try:
        from PIL import Image
    except ImportError as exc:
        raise ContractError('image_reader_dependency_missing') from exc
    with Image.open(path) as original:
        if cursor is not None and (not isinstance(cursor,dict)
                or cursor.get('v')!=READER or cursor.get('mode')!='image'):
            raise ContractError('image_cursor_invalid')
        frame=_position(cursor,'frame')
        tile=_position(cursor,'tile')
        ico_sizes=sorted(original.ico.sizes()) if original.format=='ICO' else None
        count=len(ico_sizes) if ico_sizes else getattr(original,'n_frames',1)
        if not 0<=frame<count:
            raise ContractError('image_cursor_invalid')
        if ico_sizes:original=original.ico.getimage(ico_sizes[frame])
        else:original.seek(frame)
        width,height=original.size
        native_mime={'PNG':'image/png','JPEG':'image/jpeg','WEBP':'image/webp'}.get(original.format)
        size=len(path.getbuffer()) if isinstance(path,io.BytesIO) else Path(path).stat().st_size
        if cursor is None and count==1 and native_mime and size<=MAX_NATIVE_IMAGE_BYTES:
            original.load()  # Confirm decodability; not merely the extension/header.
            data=path.getvalue() if isinstance(path,io.BytesIO) else Path(path).read_bytes()
            encoded='data:'+native_mime+';base64,'+base64.b64encode(data).decode()
            part=dict(locator=f'image:frame:1:pixels:0:0:{width}:{height}',text='',frame=1,
                      original_width=width,original_height=height,region=[0,0,width,height],
                      original_frames=1,pixels_unscaled=True,original_bytes=True)
            return _page([part],dict(v=READER,mode='image',frame=1,tile=0),True,image_url=encoded)
        step=TILE-OVERLAP
        nx=max(1,(max(0,width-TILE)+step-1)//step+1)
        ny=max(1,(max(0,height-TILE)+step-1)//step+1)
        if not 0<=tile<nx*ny:
            raise ContractError('image_cursor_invalid')
        x,y=(tile%nx)*step,(tile//nx)*step
        right,bottom=min(x+TILE,width),min(y+TILE,height)
        pixels=original.crop((x,y,right,bottom)).convert('RGBA')
        data=io.BytesIO()
        pixels.save(data,format='PNG',optimize=False)
        encoded='data:image/png;base64,'+base64.b64encode(data.getvalue()).decode()
        locator=f'image:frame:{frame+1}:pixels:{x}:{y}:{right}:{bottom}'
        next_frame,next_tile=(frame,tile+1) if tile+1<nx*ny else (frame+1,0)
        done=next_frame==count
        state={'v':READER,'mode':'image','frame':next_frame,'tile':next_tile}
        return _page([dict(locator=locator,text='',frame=frame+1,
                           original_width=width,original_height=height,
                           region=[x,y,right,bottom],original_frames=count,
                           pixels_unscaled=True)],state,done,image_url=encoded)


def _parts_page(parts,start,offset):
    """Slice one part without dropping remaining characters or locator identity."""
    if not 0<=start<len(parts):
        raise ContractError('part_cursor_invalid')
    part=parts[start]
    if not isinstance(part,dict) or not isinstance(part.get('locator'),str):
        raise ContractError('invalid_extraction_part')
    if part.get('needs_ocr'):
        raise ContractError('embedded_visual_adapter_required')
    if part.get('member_status') not in (None,'complete'):
        raise ContractError('archive_member_incomplete')
    text=part.get('text','')
    if not isinstance(text,str) or not 0<=offset<=len(text):
        raise ContractError('part_cursor_invalid')
    end=min(offset+TEXT_CHARS,len(text))
    new=dict(part,text=text[offset:end])
    if offset or end<len(text):
        new['source_locator']=part['locator']
        new['locator']=part['locator']+f'/chars:{offset}:{end}'
    # Cell values are already represented in parser text; keeping a second giant
    # cell tree would defeat the bounded input. Do not silently drop other fields.
    if 'cells' in new and text:
        new.pop('cells')
    if len(canonical(new))>PAGE_CHARS:
        raise ContractError('part_metadata_requires_pagination')
    return new,(start+1,0) if end==len(text) else (start,end)


def _text_parts_page(parts,start,offset,*,empty_xlsx=False):
    import material_description_text_batch as text_batch
    return text_batch.parts_page(sys.modules[__name__],parts,start,offset,empty_xlsx=empty_xlsx)


def _legacy_eligible(row):
    return (row.get('status')=='complete' and (row.get('method') or '').startswith('local:')
            and bool(row.get('parts')) and all(not p.get('needs_ocr') for p in row['parts']))


def _legacy_page(row,cursor):
    if cursor is not None and (cursor.get('v')!=READER or cursor.get('mode')!='legacy'):
        raise ContractError('reader_cursor_mode_changed')
    index,offset=(0,0) if cursor is None else (cursor['index'],cursor['offset'])
    parts,(index,offset)=_text_parts_page(row['parts'],index,offset)
    done=index==len(row['parts'])
    return _structural_page(_page(parts,dict(v=READER,mode='legacy',index=index,offset=offset),done),cursor)


def _position(cursor,key,default=0):
    value=default if cursor is None else cursor.get(key)
    if type(value) is not int or value<0:
        raise ContractError('reader_cursor_invalid')
    return value


def _image_part(evidence,locator,**metadata):
    """Retain native-image/tile provenance inside the source part's namespace."""
    return [dict(part,locator=locator+'/'+part['locator'],source_locator=locator,**metadata)
            for part in evidence['parts']]


def _pdf_page(path,cursor):
    """Page/text/tile cursors; do not rasterize a complete large PDF into memory.

    Visible vector/annotation content is rendered in bounded 144-dpi tiles. Each
    embedded raster is additionally read at its own native resolution, since a
    page rendering alone could discard detail in a high-resolution photograph.
    """
    try:
        import fitz
    except ImportError as exc:
        raise ContractError('pdf_dependency_missing') from exc
    if cursor and cursor.get('mode')!='pdf':
        raise ContractError('reader_cursor_mode_changed')
    number=_position(cursor,'page')
    offset=_position(cursor,'offset')
    tile=_position(cursor,'tile')
    asset=_position(cursor,'asset')
    phase='text' if cursor is None else cursor.get('phase')
    if phase not in ('text','render','asset'):
        raise ContractError('reader_cursor_invalid')
    try:
        with fitz.open(path) as document:
            if not document.is_pdf:
                raise ContractError('unconfirmed_pdf_format')
            if document.needs_pass:
                raise ContractError('encrypted_document')
            if document.embfile_count():
                raise ContractError('pdf_embedded_attachment_requires_adapter')
            if not 0<=number<document.page_count:
                raise ContractError('pdf_cursor_invalid')
            page=document.load_page(number)
            locator=f'pdf:page:{number+1}'
            # get_images lists indirect raster objects including masks. Unique
            # xrefs retain every original raster without repeated paid requests.
            images=list(dict.fromkeys((image[0],image[1]) for image in page.get_images(full=True)))
            image_info=page.get_image_info(xrefs=True)
            inline=[];inline_limits=[]
            if any(not item.get('xref') for item in image_info):
                # Inline PDF images have no xref. Their decoded native image
                # bytes are supplied by the observed PyMuPDF text-image API.
                # A 144-dpi page raster alone cannot prove native detail coverage.
                blocks=page.get_text('dict',flags=fitz.TEXT_PRESERVE_IMAGES)['blocks']
                for ordinal,item in enumerate(image_info):
                    if item.get('xref'): continue
                    matches=[block for block in blocks if block.get('type')==1
                        and len(block.get('bbox',()))==4 and all(abs(a-b)<0.01 for a,b in zip(block['bbox'],item['bbox']))
                        and block.get('width')==item['width'] and block.get('height')==item['height']]
                    if len(matches)!=1 or not matches[0].get('image'):
                        inline_limits.append('Inline raster could not be extracted separately; its visible appearance is included in the rendered page.')
                        continue
                    inline.append((ordinal,matches[0]))
            assets=len(images)+len(inline)
            visual=bool(images or image_info or page.get_drawings()
                        or page.first_annot is not None or page.first_widget is not None)
            state=dict(v=READER,mode='pdf',page=number,phase=phase,offset=0,tile=0,asset=0,image=None)
            def advance():
                state.update(page=number+1,phase='text',offset=0,tile=0,asset=0,image=None)
                return number+1==document.page_count
            if phase=='text':
                if tile or asset or (cursor and cursor.get('image') is not None):
                    raise ContractError('pdf_cursor_invalid')
                text=page.get_text('text',sort=True)
                if offset>len(text):
                    raise ContractError('pdf_cursor_invalid')
                part,(index,next_offset)=_parts_page([dict(locator=locator,text=text,page=number+1,
                    page_count=document.page_count,visual_pending=visual,limitations=inline_limits)],0,offset)
                done=False
                if index==0: state.update(offset=next_offset)
                elif visual: state.update(phase='render')
                else: done=advance()
                return _structural_page(_page([part],state,done),cursor)
            if not visual or offset:
                raise ContractError('pdf_cursor_invalid')
            if phase=='render':
                if asset or (cursor and cursor.get('image') is not None):
                    raise ContractError('pdf_cursor_invalid')
                scale=PDF_DPI/72
                bounds=page.rect
                width,height=math.ceil(bounds.width*scale),math.ceil(bounds.height*scale)
                step=TILE-OVERLAP
                nx=max(1,(max(0,width-TILE)+step-1)//step+1)
                ny=max(1,(max(0,height-TILE)+step-1)//step+1)
                if not 0<=tile<nx*ny:
                    raise ContractError('pdf_cursor_invalid')
                x,y=(tile%nx)*step,(tile//nx)*step
                right,bottom=min(x+TILE,width),min(y+TILE,height)
                clip=fitz.Rect(bounds.x0+x/scale,bounds.y0+y/scale,
                               min(bounds.x0+right/scale,bounds.x1),min(bounds.y0+bottom/scale,bounds.y1))
                raster=page.get_pixmap(matrix=fitz.Matrix(scale,scale),clip=clip,alpha=False,annots=True)
                data='data:image/png;base64,'+base64.b64encode(raster.tobytes('png')).decode()
                part=dict(locator=locator+f'/render:{PDF_DPI}dpi:pixels:{x}:{y}:{right}:{bottom}',
                    source_locator=locator,text='',page=number+1,page_count=document.page_count,
                    region=[x,y,right,bottom],render_width=width,render_height=height,
                    raster_width=raster.width,raster_height=raster.height,
                    render_dpi=PDF_DPI,rendered_page=True,original_bytes=False,
                    native_rasters_pending=assets,limitations=inline_limits)
                done=False
                if tile+1<nx*ny: state.update(tile=tile+1)
                elif assets: state.update(phase='asset')
                else: done=advance()
                return _structural_page(_page([part],state,done,image_url=data),cursor)
            if tile or not 0<=asset<assets:
                raise ContractError('pdf_cursor_invalid')
            metadata=dict(page=number+1,extracted_raster=True)
            if asset<len(images):
                xref,mask=images[asset]
                raster=document.extract_image(xref)
                if not raster or not raster.get('image'):
                    raise ContractError('pdf_embedded_image_unreadable')
                payload=raster['image']
                metadata.update(pdf_xref=xref,pdf_mask_xref=mask)
                name=f'/raster:xref:{xref}'
                if mask:
                    base=fitz.Pixmap(document,xref)
                    if base.alpha: base=fitz.Pixmap(base,0)
                    payload=fitz.Pixmap(base,fitz.Pixmap(document,mask)).tobytes('png')
                    metadata['native_mask_applied']=True
            else:
                ordinal,block=inline[asset-len(images)]
                payload=block['image'];name=f'/raster:inline:{ordinal}'
                metadata['pdf_inline_image']=True
                if block.get('mask'):
                    base=fitz.Pixmap(payload)
                    if base.alpha: base=fitz.Pixmap(base,0)
                    payload=fitz.Pixmap(base,fitz.Pixmap(block['mask'])).tobytes('png')
                    metadata['native_mask_applied']=True
            image_cursor=None if cursor is None else cursor.get('image')
            evidence=_image(io.BytesIO(payload),image_cursor)
            # This is an extracted PDF raster, not original PDF byte-for-byte.
            # Pixel dimensions remain native, including the original soft mask.
            parts=_image_part(evidence,locator+name,**metadata)
            for part in parts:
                part['extracted_bytes_unchanged']=part.get('original_bytes',False)
                part['original_bytes']=False
            done=False
            if not evidence['done']: state.update(asset=asset,image=evidence['next_cursor'])
            elif asset+1<assets: state.update(asset=asset+1)
            else: done=advance()
            return _page(parts,state,done,image_url=evidence['image_url'])
    except ContractError:
        raise
    except (ValueError,RuntimeError,OSError) as exc:
        raise ContractError('pdf_reader_failed') from exc


def _office_kind(row):
    suffix=Path(row.get('file_name') or '').suffix.lower()
    if suffix in ('.docx','.xlsx','.pptx'): return suffix[1:]
    return {'application/vnd.openxmlformats-officedocument.wordprocessingml.document':'docx',
            'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet':'xlsx',
            'application/vnd.openxmlformats-officedocument.presentationml.presentation':'pptx'}.get(
                (row.get('mime_type') or '').split(';',1)[0])


def _office_preflight(package,kind,core):
    """Do not turn an old parser's ignored chart/OLE/linked image into complete.

    Package validates traversal, duplicates, symlinks, encryption and expansion
    limits. Relationships are resolved by the existing strict package resolver.
    Nothing is extracted to paths chosen by archive members or fetched remotely.
    """
    root={'docx':'word/','xlsx':'xl/','pptx':'ppt/'}[kind]
    for name in sorted(package.names):
        if not name.startswith(root): continue
        relative=name[len(root):]
        if relative.startswith(('charts/','diagrams/','embeddings/','activeX/')) or name.endswith('vbaProject.bin'):
            raise ContractError('office_object_requires_visual_adapter')
        if not name.endswith(('.xml','.rels','.vml')): continue
        tree=package.read_xml(name)
        if name.endswith('.rels'):
            # Use the same relationship normalization as the original parser.
            from pathlib import PurePosixPath
            prefix=str(PurePosixPath(name).parent.parent)
            targets=core.relationship_targets(tree,prefix)
            ids=[rel.get('Id') for rel in tree]
            if any(not rid for rid in ids) or len(set(ids))!=len(ids):
                raise ContractError('invalid_office_relationship')
            for rel in tree:
                if (rel.get('TargetMode')!='External' and not rel.get('Type','').endswith('/hyperlink')
                        and targets.get(rel.get('Id')) not in package.names):
                    raise ContractError('office_relationship_target_unread')
        relationships=None
        for node in tree.iter():
            local=node.tag.rsplit('}',1)[-1]
            if local in ('altChunk','OLEObject','object','control','pict','AlternateContent'):
                raise ContractError('office_object_requires_visual_adapter')
            if local=='Relationship' and node.get('TargetMode')=='External' and not node.get('Type','').endswith('/hyperlink'):
                raise ContractError('office_external_content_unread')
            if kind=='docx' and local=='graphicData' and not node.get('uri','').endswith('/picture'):
                raise ContractError('office_object_requires_visual_adapter')
            if kind=='docx' and local in ('txbxContent','wsp','wgp','group','shape'):
                raise ContractError('office_object_requires_visual_adapter')
            if local=='blip':
                if relationships is None:
                    relationships,_=core.part_relationships(package,name)
                target=relationships.get(node.get('{'+core.NS['r']+'}embed'))
                if not target or target not in package.names:
                    raise ContractError('office_image_relationship_unread')
                if kind=='docx' and not target.startswith('word/media/'):
                    raise ContractError('office_image_outside_media_unread')


def _office_images(package,kind,part,core):
    """Return package image references only for a wholly supported visual part."""
    locator=part['locator']
    if kind=='docx' and locator.startswith('docx:word/media/'):
        return [locator[len('docx:'):]]
    source=part.get('source_part')
    reasons={'pptx':{'embedded_image_or_media_requires_adapter','embedded_image_requires_visual'},
             'xlsx':{'embedded_drawing_requires_adapter'}}
    if part.get('reason') not in reasons.get(kind,set()) or not source or source not in package.names:
        raise ContractError('embedded_visual_adapter_required')
    tree=package.read_xml(source)
    rels,_=core.part_relationships(package,source)
    if kind=='xlsx':
        # Only picture anchors are handled. Chart/shape/SmartArt anchors retain
        # their blocker even when another anchor on the sheet is a valid image.
        allowed={'wsDr','oneCellAnchor','twoCellAnchor','absoluteAnchor','from','to','col','colOff',
                 'row','rowOff','pos','ext','pic','nvPicPr','cNvPr','cNvPicPr','picLocks',
                 'blipFill','blip','srcRect','stretch','fillRect','spPr','xfrm','off','prstGeom',
                 'avLst','clientData','extLst','useLocalDpi'}
        if any(node.tag.rsplit('}',1)[-1] not in allowed for node in tree.iter()):
            raise ContractError('embedded_visual_adapter_required')
    images=[]
    for node in tree.iter():
        if node.tag.rsplit('}',1)[-1]!='blip': continue
        target=rels.get(node.get('{'+core.NS['r']+'}embed'))
        if not target or target not in package.names:
            raise ContractError('office_image_relationship_unread')
        if target not in images: images.append(target)
    if not images: raise ContractError('embedded_visual_adapter_required')
    return images


def _office_page(row,path,cursor,kind):
    if cursor and (cursor.get('mode')!='office' or cursor.get('kind')!=kind):
        raise ContractError('reader_cursor_mode_changed')
    import document_parser as core
    index=_position(cursor,'index');offset=_position(cursor,'offset');asset=_position(cursor,'asset')
    try:
        package=core.Package(path)
        try:
            _office_preflight(package,kind,core)
            # Existing complete/partial text is never deleted or overwritten.
            # Reuse its addressed parts when the caller already has them.
            if (row.get('method')=='local:'+kind and row.get('status') in ('complete','needs_ocr')
                and row.get('parts')):
                parts=row['parts']
            else:
                parsed=core.extract_file(path,name='source.'+kind)
                if parsed.get('status') not in ('complete','needs_ocr'):
                    raise ContractError(parsed.get('error_type') or 'office_reader_failed')
                parts=parsed['parts']
            # Include orphan media as well; no embedded payload silently vanishes
            # merely because a malformed document omitted its relationship.
            seen={part['locator'] for part in parts}
            prefix={'docx':'word/','xlsx':'xl/','pptx':'ppt/'}[kind]+'media/'
            if kind=='docx':
                parts=list(parts)+[dict(locator=kind+':'+name,text='',needs_ocr=True)
                    for name in sorted(package.names) if name.startswith(prefix) and not name.endswith('/')
                    and kind+':'+name not in seen]
            if not parts:
                if index or offset or asset: raise ContractError('part_cursor_invalid')
                return _structural_page(_page([dict(locator=kind+':confirmed_empty',text='',empty=True)],
                    dict(v=READER,mode='office',kind=kind,index=1,offset=0,asset=0,image=None),True),cursor)
            if not 0<=index<len(parts): raise ContractError('part_cursor_invalid')
            part=parts[index]
            state=dict(v=READER,mode='office',kind=kind,index=index,offset=0,asset=0,image=None)
            if not part.get('needs_ocr'):
                if asset or (cursor and cursor.get('image') is not None): raise ContractError('part_cursor_invalid')
                if kind=='xlsx':
                    import material_description_text_batch as text_batch
                    parts=text_batch.audit_empty_xlsx(path,parts,index,core)
                evidence,(next_index,next_offset)=_text_parts_page(parts,index,offset,empty_xlsx=kind=='xlsx')
                state.update(index=next_index,offset=next_offset)
                return _structural_page(_page(evidence,state,next_index==len(parts)),cursor)
            if offset: raise ContractError('part_cursor_invalid')
            images=_office_images(package,kind,part,core)
            if not 0<=asset<len(images): raise ContractError('part_cursor_invalid')
            name=images[asset]
            evidence=_image(io.BytesIO(package.z.read(name)),None if cursor is None else cursor.get('image'))
            evidence_parts=_image_part(evidence,part['locator']+'/asset:'+name,package_part=name,
                                      visual_source_locator=part['locator'])
            if not evidence['done']: state.update(asset=asset,image=evidence['next_cursor'])
            elif asset+1<len(images): state.update(asset=asset+1)
            else: state.update(index=index+1)
            return _page(evidence_parts,state,state['index']==len(parts),image_url=evidence['image_url'])
        finally:
            package.close()
    except ContractError:
        raise
    except core.ExtractionError as exc:
        raise ContractError(exc.code) from exc
    except (zipfile.BadZipFile,KeyError,ValueError,OSError) as exc:
        raise ContractError('office_reader_failed') from exc


def read_page(row,path,cursor=None,*,extract=None,_archive_depth=0):
    import material_nested_stt_reader as nested
    import material_description_text_batch as text_batch
    with text_batch.reader_policy(row):
        if _archive_depth==0:
            with nested.context(row):
                return _read_page(row,path,cursor,extract=extract,_archive_depth=_archive_depth)
        return _read_page(row,path,cursor,extract=extract,_archive_depth=_archive_depth)


def _read_page(row,path,cursor=None,*,extract=None,_archive_depth=0):
    """Caller verifies actual bytes/hash before AND after this read.

    Cursors contain positions and extractor state only; no private text. Every
    call can be recreated from the immutable retained original after a restart.
    Legacy complete parser results can be reused; they are never deleted here.
    """
    path=Path(path)  # IPC supplies a string; native/archive callers may supply Path.
    if row.get('kind') not in ('photo','document'):
        raise ContractError('source_not_retained_attachment')
    if cursor is not None:
        if not isinstance(cursor,dict) or cursor.get('v')!=READER:
            raise ContractError('reader_cursor_invalid')
    import material_nested_stt_reader as nested
    media=nested.media_format(path,row)
    if media and _archive_depth>0:
        return nested.page(row,path,cursor,sys.modules[__name__],media)
    if str(row.get('mime_type','')).lower().startswith(('audio/','video/')):
        raise ContractError('audiovisual_source_requires_stt')
    with Path(path).open('rb') as stream:
        header=stream.read(64)
    import material_description_formats as formats
    import material_description_registry as registry
    suffix=Path(row.get('file_name') or '').suffix.lower()
    route=registry.identify(path,row.get('file_name',''),row.get('mime_type',''))
    detected=route['detected_format']
    if detected in ('7z','tar','gzip','bzip2','xz'):
        from material_description_containers import archive_page
        return archive_page(row,path,cursor,sys.modules[__name__],detected,_archive_depth)
    if detected=='sqlite3':
        from material_description_sqlite import sqlite_page
        return sqlite_page(row,path,cursor,sys.modules[__name__],_archive_depth)
    if detected=='email':
        from material_description_containers import mail_page
        return mail_page(row,path,cursor,sys.modules[__name__],_archive_depth)
    if detected=='delphi_tpf0':
        if cursor is not None:raise ContractError('source_already_read')
        properties=registry.delphi_metadata(path)
        return _page([dict(locator='binary:delphi_tpf0:verified_signature',text='',
            properties=properties,verified_metadata=True,
            limitations=['Only the binary component-stream signature and size were verified. Property values and application semantics were not interpreted.'])],
            dict(v=READER,mode='metadata',format='delphi_tpf0'),True,metadata=True)
    if suffix in registry.OFFICE_ALIASES:
        return formats.office_converted_page(row,path,cursor,sys.modules[__name__],
            registry.OFFICE_ALIASES[suffix],_archive_depth)
    if detected in ('odt','ods','odp','odg') and header.startswith(b'PK'):
        return formats.office_converted_page(row,path,cursor,sys.modules[__name__],detected,_archive_depth)
    if detected=='svg':
        from material_description_svg import svg_page
        return svg_page(row,path,cursor,sys.modules[__name__],_archive_depth)
    if detected=='chm':
        from material_description_chm import chm_page
        return chm_page(row,path,cursor,sys.modules[__name__],_archive_depth)
    if route['classification']=='known_requires_adapter' and detected not in ('ole_cfb',):
        raise ContractError('known_format_requires_adapter')

    if formats.heif_header(header):
        formats.register_heif()
        return _image(path,cursor)
    if header.startswith((b'Rar!\x1a\x07\x00',b'Rar!\x1a\x07\x01\x00')):
        return formats.archive_page(row,path,cursor,sys.modules[__name__],'rar',_archive_depth)
    if suffix=='.har':
        return formats.har_page(path,cursor,sys.modules[__name__])
    if cursor and cursor.get('mode')=='converted_office':
        return formats.office_converted_page(row,path,cursor,sys.modules[__name__],cursor['kind'],_archive_depth)
    if header.lstrip().startswith(b'{\\rtf'):
        return formats.office_converted_page(row,path,cursor,sys.modules[__name__],'rtf',_archive_depth)
    if header.startswith(b'\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1') or suffix in ('.doc','.xls','.ppt','.rtf'):
        kind=suffix.lstrip('.') if suffix in ('.doc','.xls','.ppt','.rtf') else 'doc'
        return formats.office_converted_page(row,path,cursor,sys.modules[__name__],kind,_archive_depth)
    if suffix in ('.odt','.ods','.odp') and header.startswith(b'PK'):
        return formats.office_converted_page(row,path,cursor,sys.modules[__name__],suffix[1:],_archive_depth)
    metadata=_metadata(path)
    if metadata is not None:
        if cursor is not None:
            raise ContractError('source_already_read')
        return _page([dict(locator='executable:verified_headers',text='',properties=metadata,
                           verified_metadata=True)],{'v':READER,'mode':'metadata'},True,metadata=True)
    image_magic=(header.startswith((b'\x89PNG\r\n\x1a\n',b'\xff\xd8\xff',b'GIF87a',b'GIF89a',b'BM',b'II*\0',b'MM\0*'))
                 or (header[:4]==b'RIFF' and header[8:12]==b'WEBP'))
    image_magic=image_magic or header.startswith(b'\0\0\1\0')
    if image_magic:
        if cursor and cursor.get('mode')!='image':
            raise ContractError('reader_cursor_mode_changed')
        return _image(path,cursor)
    if Path(row.get('file_name','')).suffix.lower() in ('.exe','.dll','.com','.elf'):
        raise ContractError('unconfirmed_executable_format')
    office_kind=_office_kind(row)
    if header.startswith(b'PK'):
        office_kind=formats.sniff_ooxml(path) or office_kind
    # Existing in-progress stream/legacy jobs retain their cursor semantics.
    # Newly queued originals receive native PDF/Office readers; complete legacy
    # text remains in the existing database and can still be addressed there.
    if cursor is None or cursor.get('mode') in ('pdf','office'):
        if header.startswith(b'%PDF-'):
            return _pdf_page(path,cursor)
        office=office_kind
        if office and header.startswith(b'PK'):
            try:return _office_page(row,path,cursor,office)
            except ContractError as exc:
                if str(exc) not in ('office_object_requires_visual_adapter','embedded_visual_adapter_required'):raise
                return formats.office_converted_page(row,path,cursor,sys.modules[__name__],office,_archive_depth)
    if header.startswith(b'PK') and not office_kind and (cursor is None or cursor.get('mode')=='archive'):
        return formats.archive_page(row,path,cursor,sys.modules[__name__],'zip',_archive_depth)
    if suffix=='.vcf':
        return formats.vcard_page(path,cursor,sys.modules[__name__])
    if (formats.text_source_name(row.get('file_name')) or suffix in registry.TEXT_EXTRA_SUFFIXES
            or Path(row.get('file_name') or '').name.lower() in registry.TEXT_EXTRA_NAMES):
        # Empty source modules/configs are valid. The streaming parser validates
        # every byte and rejects malformed encoding or NULs before emitting parts.
        if path.stat().st_size and not formats.inferred_text(path):
            raise ContractError('xml_encoding_invalid' if suffix=='.xml' else 'text_encoding_invalid')
        row=dict(row,file_name='source.txt',mime_type='text/plain')
    if (suffix in ('','.bin') or (route['family']=='text' and suffix not in ('.txt','.md','.csv','.tsv','.srt','.vtt','.html','.css','.json'))) and (formats.inferred_text(path) or path.stat().st_size==0):
        row=dict(row,file_name='source.txt',mime_type='text/plain')
    elif route['classification']=='opaque_binary':
        import material_element_exclusion
        exclusion=material_element_exclusion.reader_page(row,path,cursor)
        if exclusion is not None:return exclusion
        raise ContractError('unidentified_binary_format')
    legacy=_legacy_eligible(row)
    mode='legacy' if legacy else 'stream'
    if cursor and cursor.get('mode')!=mode:
        raise ContractError('reader_cursor_mode_changed')
    if legacy:
        return _legacy_page(row,cursor)
    if extract is None:
        from document_stream_parser import extract_batch
        extract=extract_batch
    base=None if cursor is None else cursor['parser']
    index,offset=(0,0) if cursor is None else (cursor['index'],cursor['offset'])
    parsed=extract(path,name=row.get('file_name'),mime=row.get('mime_type'),cursor=base,
                   max_chars=4*1024*1024,max_parts=256,max_members=32)
    if parsed.get('status')!='ok':
        raise ContractError(parsed.get('error_type') or 'reader_failed')
    if parsed.get('incomplete'):
        raise ContractError(parsed.get('error_type') or 'source_incomplete')
    if parsed.get('pending_visual'):
        raise ContractError('embedded_visual_adapter_required')
    if not parsed.get('parts'):
        if not parsed.get('done'):
            raise ContractError('reader_no_progress')
        # A genuinely empty supported source is useful evidence, not a parser failure.
        return _structural_page(_page([dict(locator='document:confirmed_empty',text='',empty=True)],
                     dict(v=READER,mode=mode,parser=parsed['cursor'],index=0,offset=0),True),cursor)
    parts,(index,offset)=_text_parts_page(parsed['parts'],index,offset)
    consumed=index==len(parsed['parts'])
    done=consumed and parsed['done'] is True
    state=dict(v=READER,mode=mode,parser=parsed['cursor'] if consumed else base,
               index=0 if consumed else index,offset=0 if consumed else offset)
    return _structural_page(_page(parts,state,done),cursor)


def read_fragment(row,path,request,*,extract=None):
    """Addressed exact reader for Hermes; source path stays broker-owned."""
    locator=request.get('locator')
    cursor=request.get('cursor')
    if locator is not None and (not isinstance(locator,str) or not locator or len(locator)>4096):
        raise ContractError('invalid_locator')
    page=read_page(row,path,cursor,extract=extract)
    if locator is not None and not any(p['locator']==locator or p.get('source_locator')==locator for p in page['parts']):
        return {'status':'locator_not_in_page','next_cursor':page['next_cursor'],'done':page['done']}
    return dict(page,status='ok',content_kind='original_fragment')


def isolated(row,path,cursor=None,*,python_executable):
    import material_description_text_batch as text_batch
    with text_batch.reader_policy(row):
        return _isolated(row,path,cursor,python_executable=python_executable)


def _isolated(row,path,cursor=None,*,python_executable):
    """Only the broker can supply this path; source JSON excludes legacy full text."""
    # Filename/MIME are not proof of format. Do not bypass new visual readers
    # for a legacy PDF/image stored with a wrong extension or a misleading name.
    with Path(path).open('rb') as original:
        header=original.read(64)
    rich_magic=(header.startswith((b'%PDF-',b'PK',b'\x89PNG\r\n\x1a\n',b'\xff\xd8\xff',
                                  b'GIF87a',b'GIF89a',b'BM',b'II*\0',b'MM\0*',b'MZ',b'\x7fELF',
                                  b'Rar!',b'\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1'))
                or (header[:4]==b'RIFF' and header[8:12]==b'WEBP') or header[4:8]==b'ftyp' or header.lstrip().startswith(b'{\\rtf'))
    import material_description_registry as registry
    identified=registry.identify(path,row.get('file_name',''),row.get('mime_type',''))
    new_route=identified['family'] in ('archive','mail','configuration','database') or identified['detected_format']=='svg' or Path(row.get('file_name') or '').suffix.lower() in registry.OFFICE_ALIASES
    if (_legacy_eligible(row) and not rich_magic and not new_route and not _office_kind(row)
            and row.get('kind')!='photo' and Path(row.get('file_name') or '').suffix.lower() not in ('.pdf','.har','.vcf','.doc','.xls','.ppt','.rtf','.odt','.ods','.odp')):
        return _legacy_page(row,cursor)
    import document_stream_parser
    module_root=str(Path(document_stream_parser.__file__).resolve().parent)
    module_path=os.pathsep.join([module_root,os.environ.get('PYTHONPATH','')]).rstrip(os.pathsep)
    safe={k:row[k] for k in ('kind','file_name','mime_type','status','method')}
    for internal in ('_nested_stt_replay','_nested_stt_extract','_server_text_batch'):
        if internal in row:safe[internal]=row[internal]
    request=dict(row=safe,path=str(path),cursor=cursor)
    if len(canonical(request).encode())>65536:
        raise ContractError('reader_request_too_large')
    with tempfile.TemporaryDirectory(prefix='ns-description-reader-') as temp:
        target=Path(temp)/'result.json'
        try:
            process=subprocess.run([python_executable,'-B',str(Path(__file__).resolve()),'--worker',str(target)],
                input=canonical(request).encode(),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                timeout=90,env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PYTHONNOUSERSITE='1',PYTHONPATH=module_path))
        except subprocess.TimeoutExpired as exc:
            raise ContractError('reader_timeout') from exc
        if process.returncode or not target.is_file() or target.stat().st_size>MAX_EVIDENCE_BYTES+1024:
            raise ContractError('reader_process_failed')
        result=json.loads(target.read_text())
        if result.get('status')=='error':
            raise ContractError(result['error_type'])
        return result


def diagnose_isolated(row,path,cursor=None,*,python_executable):
    """Broker-only metadata diagnosis of an original it has already authorized."""
    import document_stream_parser
    module_root=str(Path(document_stream_parser.__file__).resolve().parent)
    module_path=os.pathsep.join([module_root,os.environ.get('PYTHONPATH','')]).rstrip(os.pathsep)
    safe={k:row[k] for k in ('kind','file_name','mime_type','status','method') if k in row}
    request=dict(action='diagnose',row=safe,path=str(path),cursor=cursor)
    if len(canonical(request).encode())>65536:raise ContractError('reader_request_too_large')
    with tempfile.TemporaryDirectory(prefix='ns-format-diagnostic-') as temp:
        destination=Path(temp)/'result.json'
        try:
            process=subprocess.run([python_executable,'-B',str(Path(__file__).resolve()),'--worker',str(destination)],
                input=canonical(request).encode(),stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                timeout=90,env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PYTHONNOUSERSITE='1',PYTHONPATH=module_path))
        except subprocess.TimeoutExpired as exc:raise ContractError('reader_timeout') from exc
        if process.returncode or not destination.is_file() or destination.stat().st_size>MAX_EVIDENCE_BYTES:
            raise ContractError('reader_process_failed')
        result=json.loads(destination.read_text())
        if result.get('status')=='error':raise ContractError(result['error_type'])
        return result


def _worker(destination):
    import resource
    resource.setrlimit(resource.RLIMIT_CPU,(60,61))
    resource.setrlimit(resource.RLIMIT_AS,(1536*1024*1024,1536*1024*1024))
    resource.setrlimit(resource.RLIMIT_FSIZE,(128*1024*1024+1024,128*1024*1024+1024))
    raw=sys.stdin.buffer.read(65537)
    if len(raw)>65536:
        raise SystemExit(2)
    request=json.loads(raw)
    action=request.pop('action','read')
    if set(request)!={'row','path','cursor'} or action not in ('read','diagnose'):
        raise SystemExit(2)
    try:
        if action=='diagnose':
            from material_description_registry import diagnose
            result=diagnose(**request)
        else:
            result=read_page(**request)
    except ContractError as error:
        result={'status':'error','error_type':str(error)}
    with Path(destination).open('xb') as target:
        target.write(canonical(result).encode())


if __name__=='__main__':
    if len(sys.argv)!=3 or sys.argv[1]!='--worker':
        raise SystemExit('Internal reader only')
    _worker(sys.argv[2])
