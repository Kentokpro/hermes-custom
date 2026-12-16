"""Audited server evidence for proved blank structural text fragments.

Never treats absence of native text as absence of visuals or file contents.
Preserves the paid attempt, receipt and prior parts; advances one exact cursor.
"""
import hashlib
import re
from material_description_contract import ContractError, canonical, MODEL, REASONING, PIPELINE
POLICY='recognized-content-v1'
STRUCTURAL_POLICY='structural-fragment-v1'
TABLE='hermes_ext_material_description_repairs'
ERROR='empty_or_invalid_description'


def technical_result(page,cursor):
    """Strict whitelist, no interpretation of arbitrary model/source prose."""
    if (not isinstance(page,dict) or page.get('done') is not False or
        page.get('source_complete') is not True or (page.get('image_url') and _white_pdf_part(page) is None) or
        page.get('allow_metadata_only') is not False or page.get('stage')!='describe'):
        raise ContractError('structural_fragment_not_eligible')
    parts=page.get('parts');nxt=page.get('next_cursor')
    if not isinstance(parts,list) or len(parts)!=1 or not isinstance(nxt,dict) or not isinstance(cursor,dict) or nxt==cursor:
        raise ContractError('structural_fragment_not_eligible')
    p=parts[0]
    if not isinstance(p,dict) or p.get('text')!='' or not isinstance(p.get('locator'),str) or page.get('coverage')!=[p['locator']]:
        raise ContractError('structural_fragment_not_eligible')
    locator=p['locator'];mode=cursor.get('mode');kind=None
    if (mode=='stream' and nxt.get('mode')=='stream' and locator.startswith('zip:') and
        set(p)=={'locator','text','member_name','member_size','member_status','member_error','needs_ocr'} and
        p['needs_ocr'] is False and p['member_status']=='complete' and p['member_error'] is None and
        isinstance(p['member_name'],str) and type(p['member_size']) is int and p['member_size']>=0 and
        nxt.get('parser')==cursor.get('parser') and type(cursor.get('index')) is int and nxt.get('index')==cursor['index']+1):
        kind='archive_member_header'
        text='Служебная запись об участнике архива. Содержимое участника обрабатывается отдельными последующими фрагментами; эта запись не является его описанием.'
    elif (mode in ('office','converted_office') and cursor.get('kind')=='docx' and
          nxt.get('mode')==mode and nxt.get('kind')=='docx' and
          re.fullmatch(r'docx:word/[A-Za-z0-9_./-]+/body:\d+/p:\d+',locator) and
          p.get('needs_ocr') is False and set(p) in ({'locator','text','needs_ocr'},{'locator','text','needs_ocr','source_route'}) and
          (mode!='converted_office' or (cursor.get('phase')=='native' and p.get('source_route')=='native_office')) and
          type(cursor.get('index')) is int and
          ((nxt.get('index')==cursor['index']+1 and (mode=='office' or nxt.get('phase')=='native')) or
           (mode=='converted_office' and nxt.get('phase')=='pdf' and nxt.get('index')==0))):
        kind='office_native_text_empty'
        text='В этом отдельном текстовом фрагменте документа извлечённый текст отсутствует. Это не заключение об отсутствии изображений, объектов или содержания всего документа.'
    elif (mode=='pdf' and cursor.get('phase')=='text' and nxt.get('mode')=='pdf' and
          nxt.get('phase')=='render' and nxt.get('page')==cursor.get('page') and
          set(p)=={'locator','text','page','page_count','visual_pending','limitations'} and
          re.fullmatch(r'pdf:page:\d+',locator) and p['visual_pending'] is True and p['limitations']==[] and
          type(p['page']) is int and type(p['page_count']) is int and 1<=p['page']<=p['page_count'] and
          p['page']==cursor.get('page',-1)+1):
        kind='pdf_native_text_empty_visual_pending'
        text='В текстовом слое этой страницы PDF извлечённый текст отсутствует. Визуальное содержимое страницы ещё подлежит обработке следующим фрагментом; страница не признана пустой.'
    if kind is None:raise ContractError('structural_fragment_not_eligible')
    return dict(description=text,uncertainties=[],coverage=page['coverage'],
        coverage_basis='server_observed_structural_fragment',scope='verified_metadata',
        complete=True,source_complete=True,completion_policy=STRUCTURAL_POLICY,
        processing_status='technical_fragment_recorded',
        provenance={'producer':'server','kind':kind,'model_generated':False,
                    'semantic_content_described':False,'whole_source_complete':False})


def verified_receipt(row,receipt):
    from material_description_outcomes import identity,digest,safe_payload,terminal_core,OutcomeJournalError
    import uuid
    try:
        ident=receipt['identity'];payload=safe_payload(receipt['retained_terminal'])
        if (ident!=identity(row,ident) or receipt.get('format')!=1 or receipt.get('outcome')!='result' or
            payload.get('outcome')!='result' or payload.get('model')!=MODEL or payload.get('reasoning')!=REASONING or
            receipt.get('terminal_sha256')!=digest(payload) or receipt.get('terminal_core_sha256')!=digest(terminal_core(payload))):raise ValueError()
        result=payload.get('result')
        if not isinstance(result,dict) or result.get('description')!='':raise ValueError()
        token=uuid.UUID(ident['claim_token'])
    except (KeyError,TypeError,ValueError,OutcomeJournalError):
        raise ContractError('structural_receipt_not_verified') from None
    return ident,token


def structural_snapshot(db,row,receipt):
    from material_description_store import maintenance_open,allowed_description
    if not maintenance_open(db):return dict(status='draining',model_calls=0)
    if not allowed_description(db,row):raise ContractError('historical_description_not_authorized')
    ident,token=verified_receipt(row,receipt);key=(row['message_id'],row['version'])
    saved=db.execute('SELECT original_result,source_sha256,repaired_result FROM public.'+TABLE+' WHERE claim_token=%s AND policy=%s',(token,POLICY)).fetchone()
    if saved:
        if saved[2].get('completion_policy')!=STRUCTURAL_POLICY or saved[2].get('provenance',{}).get('producer')!='server':raise ContractError('structural_repair_policy_conflict')
        if canonical(saved[0])!=canonical(receipt) or saved[1]!=row['source_sha256']:raise ContractError('structural_receipt_conflict')
        return dict(status='already_repaired',model_calls=0)
    job=db.execute('''SELECT source_sha256,pipeline,model,reasoning,state,error_type,source_complete,
        stage,next_part,cursor,stage_done FROM public.hermes_ext_material_description_jobs
        WHERE message_id=%s AND source_version=%s FOR UPDATE''',key).fetchone()
    if not job or job[:4]!=(row['source_sha256'],PIPELINE,MODEL,REASONING):raise ContractError('structural_source_or_route_changed')
    if job[4:6]!=('blocked',ERROR):return dict(status='not_eligible',model_calls=0)
    if job[6] is not True or job[7]!=0 or job[10] is not False:raise ContractError('structural_stage_not_eligible')
    parts=db.execute('''SELECT claim_token,stage,part_index,request_id,input_sha256,state,error_type,
        next_cursor,coverage,source_done,source_complete,allow_metadata_only
        FROM public.hermes_ext_material_description_parts WHERE message_id=%s AND source_version=%s
        ORDER BY stage,part_index FOR UPDATE''',key).fetchall()
    p=next((p for p in parts if p[0]==token),None)
    if (not p or p[1:5]!=(ident['stage'],ident['part_index'],ident['request_id'],ident['input_sha256']) or
        p[1:3]!=job[7:9] or p[5:7]!=('invalid',ERROR) or p[9] is not False or p[10] is not True or p[11] is not False):
        raise ContractError('structural_attempt_changed')
    if any(x[5]!='done' for x in parts if x[0]!=token):raise ContractError('structural_unresolved_parts')
    if db.execute("SELECT EXISTS(SELECT FROM public.hermes_ext_material_claims WHERE message_id=%s AND version=%s AND state IN ('claimed','dispatched','unknown'))",key).fetchone()[0]:raise ContractError('legacy_visual_outcome_unresolved')
    if db.execute('SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_slots WHERE claim_token=%s)',(token,)).fetchone()[0]:raise ContractError('structural_slot_still_held')
    return dict(status='structural_probe',cursor=job[9],part_index=p[2],claim_token=str(token),
        input_sha256=p[4],next_cursor=p[7],coverage=p[8],prior_parts=len(parts)-1)


def repair_structural(db,row,snapshot,page,receipt,*,apply=False):
    from psycopg.types.json import Jsonb
    if type(apply) is not bool:raise ContractError('invalid_structural_apply')
    current=structural_snapshot(db,row,receipt)
    if current['status']!='structural_probe':return current
    if canonical(current)!=canonical(snapshot):raise ContractError('structural_snapshot_changed')
    fields=('parts','coverage','next_cursor','done','source_complete','allow_metadata_only','stage')
    body={key:page[key] for key in fields if key in page}
    if 'image_url' in page:body['image_url']=page['image_url']
    sha=hashlib.sha256(canonical(body).encode()).hexdigest()
    if (sha!=page.get('input_sha256') or sha!=current['input_sha256'] or
        page.get('next_cursor')!=current['next_cursor'] or page.get('coverage')!=current['coverage']):
        raise ContractError('structural_input_changed')
    observed=_auto_result(page,current['cursor'])
    if observed is not None and observed.get('provenance',{}).get('kind')=='pdf_render_tile_confirmed_white':
        result=observed
    else:
        result=technical_result(page,current['cursor'])
    result['provenance']['input_sha256']=sha
    if not apply:return dict(status='structural_verified',source_kind=result['provenance']['kind'],prior_parts_preserved=current['prior_parts'],model_calls=0)
    token=current['claim_token'];key=(row['message_id'],row['version'])
    db.execute('''INSERT INTO public.hermes_ext_material_description_repairs
        (claim_token,policy,message_id,source_version,source_sha256,original_result,repaired_result,reason)
        VALUES(%s,%s,%s,%s,%s,%s,%s,'technical_fields_from_source')''',
        (token,POLICY,*key,row['source_sha256'],Jsonb(receipt),Jsonb(result)))
    db.execute("UPDATE public.hermes_ext_material_description_parts SET state='done',result=%s,error_type=NULL,updated_at=now() WHERE claim_token=%s",(Jsonb(result),token))
    db.execute("""UPDATE public.hermes_ext_material_description_jobs SET cursor=%s,next_part=next_part+1,
        stage_done=false,state='pending',error_type=NULL,updated_at=now()
        WHERE message_id=%s AND source_version=%s""",(Jsonb(current['next_cursor']),*key))
    return dict(status='structural_repaired',model_calls=0,prior_parts_preserved=current['prior_parts'],next_step='continue_source',source_kind=result['provenance']['kind'])


def historical_receipt(db,request):
    """Acknowledge exact old empty reply without replacing server evidence."""
    from material_description_outcomes import safe_payload,terminal_core
    import uuid
    try:token=uuid.UUID(request['claim_token'])
    except (KeyError,TypeError,ValueError):return None
    saved=db.execute('SELECT original_result,repaired_result FROM public.'+TABLE+' WHERE claim_token=%s AND policy=%s',(token,POLICY)).fetchone()
    if not saved:return None
    if saved[1].get('completion_policy')!=STRUCTURAL_POLICY or saved[1].get('provenance',{}).get('producer')!='server':return None
    old=saved[0]
    if any(request.get(k)!=v for k,v in old['identity'].items()):raise ContractError('structural_receipt_identity_conflict')
    keys=('outcome','model','reasoning','provider','result','error_type','http_status','retry_after')
    incoming=safe_payload({k:v for k,v in request.items() if k in keys})
    if canonical(terminal_core(incoming))!=canonical(terminal_core(old['retained_terminal'])):
        raise ContractError('structural_receipt_payload_conflict')
    return dict(status='already_recorded',receipt_accepted=True,result_preserved=False,
                structural_evidence_preserved=True)


def run(message_ids,*,apply=False,rpc=None,receipt_loader=None):
    from material_description_protocol import call
    from material_description_repair import load_receipt
    rpc=rpc or call;receipt_loader=receipt_loader or load_receipt
    if (not message_ids or len(message_ids)>6 or any(type(x) is not int or x<1 for x in message_ids) or
        len(set(message_ids))!=len(message_ids)):
        raise ContractError('invalid_structural_message_ids')
    wanted=set(message_ids);items={};after=0
    for _ in range(100):
        if not wanted-set(items):break
        page=rpc(dict(action='list_description_repairs',after=after,limit=100))
        for item in page['items']:
            if item['message_id'] in wanted and item.get('repair_kind')=='technical_fields':items[item['message_id']]=item
        nxt=page.get('next_after')
        if not page['items'] or nxt is None or nxt<=after:break
        after=nxt
    results=[]
    for mid in message_ids:
        item=items.get(mid)
        if item is None:
            results.append(dict(message_id=mid,status='not_current_candidate'));continue
        try:
            reply=rpc(dict(item,action='repair_structural_description',receipt=receipt_loader(item),apply=apply))
            results.append(dict(reply,message_id=mid))
        except ContractError as exc:results.append(dict(message_id=mid,status='error',error_type=str(exc)))
        except Exception as exc:
            results.append(dict(message_id=mid,status='acknowledgement_unknown',error_type=type(exc).__name__))
            return dict(status='acknowledgement_unknown',results=results,model_calls=0)
    errors=any(r['status'] not in ('structural_repaired','structural_verified','already_repaired') for r in results)
    return dict(status='completed_with_exceptions' if errors else 'completed',apply=apply,results=results,model_calls=0)



AUTO_REVISION='reader-structural-auto-v2'
PROOF_FIELD='_server_structural_fragment'
PROOF_REVISION='server-empty-fragment-v1'
PAGE_FIELDS=('parts','coverage','next_cursor','done','source_complete','allow_metadata_only','stage')
XLSX_EMPTY_KIND='office_native_empty_xlsx_cells'


def _empty_xlsx_parts(page,*,wrapped=False):
    from material_description_text_batch import empty_xlsx_cell,MAX_PARTS
    parts=page.get('parts')
    if (not isinstance(parts,list) or not 1<=len(parts)<=MAX_PARTS
        or not all(empty_xlsx_cell(p,wrapped=wrapped) for p in parts)):
        return False
    coverage=[p['locator'] for p in parts]
    return (len(set(coverage))==len(coverage) and page.get('coverage')==coverage
            and len({p['sheet'] for p in parts})==1)


def _xlsx_native_kind(page,cursor):
    """Only contiguous parser cells; no phase, visual or formula is skipped."""
    if not _empty_xlsx_parts(page) or page.get('image_url'):return None
    from material_description_text_batch import classification_cursor
    try:
        cur=classification_cursor(cursor) if cursor is not None else None
        nxt=classification_cursor(page['next_cursor'])
    except ContractError:return None
    mode=nxt.get('mode');count=len(page['parts'])
    if mode not in ('office','converted_office') or nxt.get('kind')!='xlsx':return None
    keys=({'v','mode','kind','index','offset','asset','image'} if mode=='office' else
          {'v','mode','kind','phase','index','offset','child'})
    if set(nxt)!=keys or nxt['v']!='attachment-reader-v1' or type(nxt['offset']) is not int or nxt['offset']!=0:return None
    if cur is not None and (set(cur)!=keys or cur['v']!='attachment-reader-v1' or cur['mode']!=mode or cur['kind']!='xlsx'
        or type(cur['offset']) is not int or cur['offset']!=0):return None
    index=0 if cur is None else cur['index']
    if type(index) is not int or index<0 or type(nxt['index']) is not int:return None
    if mode=='office':
        if (nxt['asset']!=0 or nxt['image'] is not None or (cur is not None and (cur['asset']!=0 or cur['image'] is not None))
            or any('source_route' in p for p in page['parts']) or nxt['index']!=index+count):return None
    else:
        if (page['done'] is not False or nxt['child'] is not None
            or (cur is not None and (cur['phase']!='native' or cur['child'] is not None))
            or any(p.get('source_route')!='native_office' for p in page['parts'])):return None
        if not ((nxt['phase']=='native' and nxt['index']==index+count) or (nxt['phase']=='pdf' and nxt['index']==0)):return None
    return XLSX_EMPTY_KIND


def page_digest(page):
    body={k:page[k] for k in PAGE_FIELDS if k in page}
    if 'image_url' in page:body['image_url']=page['image_url']
    return hashlib.sha256(canonical(body).encode()).hexdigest()



def _white_rgb_png(data_url):
    """Return dimensions only for a CRC-valid, bounded, entirely white RGB PNG."""
    import base64,struct,zlib
    if not isinstance(data_url,str) or not data_url.startswith('data:image/png;base64,') or len(data_url)>2*1024*1024:
        return None
    try:
        data=base64.b64decode(data_url.split(',',1)[1],validate=True)
        if not data.startswith(b'\x89PNG\r\n\x1a\n'):return None
        pos=8;shape=None;compressed=bytearray();ended=False
        while pos<len(data):
            if pos+12>len(data):return None
            size=struct.unpack_from('>I',data,pos)[0];kind=data[pos+4:pos+8];end=pos+12+size
            if end>len(data) or size>2*1024*1024:return None
            body=data[pos+8:pos+8+size]
            if zlib.crc32(kind+body)&0xffffffff!=struct.unpack_from('>I',data,pos+8+size)[0]:return None
            if kind==b'IHDR':
                if shape is not None or pos!=8 or size!=13:return None
                width,height,depth,color,compression,filtering,interlace=struct.unpack('>IIBBBBB',body)
                if not 1<=width<=1024 or not 1<=height<=1024 or (depth,color,compression,filtering,interlace)!=(8,2,0,0,0):return None
                shape=(width,height)
            elif kind==b'IDAT':
                if shape is None:return None
                compressed.extend(body)
            elif kind==b'IEND':
                if size or end!=len(data):return None
                ended=True;break
            elif kind[0]&32==0:
                return None
            pos=end
        if not ended or shape is None:return None
        width,height=shape;stride=width*3;expected=height*(stride+1)
        decompressor=zlib.decompressobj();pixels=decompressor.decompress(bytes(compressed),expected+1)
        if len(pixels)!=expected or not decompressor.eof or decompressor.unconsumed_tail or decompressor.unused_data:return None
        previous=bytearray(stride);offset=0
        for y in range(height):
            filter_type=pixels[offset];offset+=1
            if filter_type>4:return None
            current=bytearray(pixels[offset:offset+stride]);offset+=stride
            for i in range(stride):
                left=current[i-3] if i>=3 else 0;up=previous[i];upperleft=previous[i-3] if i>=3 else 0
                if filter_type==1:predictor=left
                elif filter_type==2:predictor=up
                elif filter_type==3:predictor=(left+up)//2
                elif filter_type==4:
                    value=left+up-upperleft
                    a,b,c=abs(value-left),abs(value-up),abs(value-upperleft)
                    predictor=left if a<=b and a<=c else up if b<=c else upperleft
                else:predictor=0
                current[i]=(current[i]+predictor)&255
                if current[i]!=255:return None
            previous=current
        return shape
    except (ValueError,TypeError,struct.error,zlib.error):
        return None

def _white_pdf_part(page):
    parts=page.get('parts')
    if not isinstance(parts,list) or len(parts)!=1 or not isinstance(parts[0],dict):return None
    p=parts[0]
    required={'locator','source_locator','text','page','page_count','region','render_width','render_height',
              'raster_width','raster_height','render_dpi','rendered_page','original_bytes',
              'native_rasters_pending','limitations'}
    wrappers={'archive_member_index','archive_member','archive_member_count','archive_member_size','source_route','office_format','macros_executed','external_links_fetched','package_part','mail_part_index','mail_part_count','mail_content_type'}
    if (not required<=set(p) or set(p)-(required|wrappers) or p['text']!='' or p['rendered_page'] is not True or p['original_bytes'] is not False
        or p['render_dpi']!=144 or p['limitations']!=[]):return None
    if _white_rgb_png(page.get('image_url'))!=(p['raster_width'],p['raster_height']):return None
    return p

def _empty_page(page):
    if (not isinstance(page,dict) or type(page.get('done')) is not bool or
        page.get('source_complete') is not True or (page.get('image_url') and _white_pdf_part(page) is None) or
        page.get('allow_metadata_only') is not False or page.get('stage')!='describe'):
        return None
    parts=page.get('parts')
    if not isinstance(parts,list) or not parts or not isinstance(parts[0],dict):return None
    if len(parts)>1 and not _empty_xlsx_parts(page,wrapped=True):return None
    part=parts[0]
    if part.get('needs_ocr') is True or part.get('member_error') or part.get('member_status') not in (None,'complete'):return None
    if part.get('text')!='' or not isinstance(part.get('locator'),str) or page.get('coverage')!=[p['locator'] for p in parts]:return None
    if not isinstance(page.get('next_cursor'),dict):return None
    return part


def _native_kind(page,cursor):
    """Classify only parser-owned leaf evidence, never a source's prose."""
    p=_empty_page(page)
    if p is None:return None
    from material_description_text_batch import classification_cursor
    try:
        nxt=classification_cursor(page['next_cursor']);cur=classification_cursor(cursor) or {}
    except ContractError:return None
    mode=nxt.get('mode');loc=p['locator']
    if nxt==cursor:return None
    xlsx=_xlsx_native_kind(page,cursor)
    if xlsx is not None:return xlsx
    if len(page['parts'])!=1:return None
    if page.get('image_url'):
        if mode!='pdf' or _white_pdf_part(page) is None or not isinstance(cursor,dict):return None
        if (set(cur)!={'v','mode','page','phase','offset','tile','asset','image'} or
            cur.get('v')!='attachment-reader-v1' or cur.get('mode')!='pdf' or cur.get('phase')!='render' or
            cur.get('offset')!=0 or cur.get('asset')!=0 or cur.get('image') is not None):return None
        n,t=cur.get('page'),cur.get('tile')
        if any(type(x) is not int for x in (n,t,p['page'],p['page_count'],p['render_width'],p['render_height'],p['native_rasters_pending'])):return None
        if (n<0 or t<0 or p['page']!=n+1 or not 1<=p['page']<=p['page_count'] or
            p['native_rasters_pending']<0 or p['render_width']<1 or p['render_height']<1):return None
        width,height=p['render_width'],p['render_height'];step=480
        nx=max(1,(max(0,width-512)+step-1)//step+1)
        ny=max(1,(max(0,height-512)+step-1)//step+1)
        if t>=nx*ny:return None
        x,y=(t%nx)*step,(t//nx)*step;right,bottom=min(x+512,width),min(y+512,height)
        if (p['region']!=[x,y,right,bottom] or p['source_locator']!=f'pdf:page:{n+1}' or
            loc!=f'pdf:page:{n+1}/render:144dpi:pixels:{x}:{y}:{right}:{bottom}'):return None
        expected=dict(v='attachment-reader-v1',mode='pdf',page=n,phase='render',offset=0,tile=0,asset=0,image=None)
        if t+1<nx*ny:expected['tile']=t+1;done=False
        elif p['native_rasters_pending']>0:expected['phase']='asset';done=False
        else:expected.update(page=n+1,phase='text');done=n+1==p['page_count']
        if nxt!=expected or page['done'] is not done:return None
        return 'pdf_render_tile_confirmed_white'
    if mode=='pdf' and set(p)=={'locator','text','page','page_count','visual_pending','limitations'}:
        n=0 if cursor is None else cur.get('page')
        if (cursor is not None and (cur.get('mode')!='pdf' or cur.get('phase')!='text' or cur.get('offset')!=0)):
            return None
        if (type(n) is not int or type(p['page_count']) is not int or p['page_count']<1 or
            p['page']!=n+1 or not 1<=p['page']<=p['page_count'] or loc!=f'pdf:page:{n+1}' or p['limitations']!=[]):return None
        if p['visual_pending'] is True and nxt.get('page')==n and nxt.get('phase')=='render' and not page['done']:
            return 'pdf_native_text_empty_visual_pending'
        if (p['visual_pending'] is False and nxt.get('page')==n+1 and nxt.get('phase')=='text' and
            page['done']==(n+1==p['page_count'])):
            return 'pdf_page_confirmed_empty'
    if mode in ('office','converted_office') and nxt.get('kind')=='docx':
        allowed=({'locator','text','needs_ocr'} if mode=='office' else {'locator','text','needs_ocr','source_route'})
        if set(p)==allowed and p.get('needs_ocr') is False and re.fullmatch(r'docx:word/[A-Za-z0-9_./-]+/body:\d+/p:\d+',loc):
            index=0 if cursor is None else cur.get('index')
            if cursor is not None and (cur.get('mode')!=mode or cur.get('kind')!='docx' or cur.get('offset')!=0):return None
            if mode=='converted_office' and ((cursor is not None and cur.get('phase')!='native') or p.get('source_route')!='native_office'):return None
            if type(index) is int and ((nxt.get('index')==index+1 and (mode=='office' or nxt.get('phase')=='native')) or
                (mode=='converted_office' and nxt.get('phase')=='pdf' and nxt.get('index')==0 and not page['done'])):
                return 'office_native_text_empty'
    if mode=='stream' and loc.startswith('zip:'):
        if (set(p)=={'locator','text','member_name','member_size','member_status','member_error','needs_ocr'} and
            p['needs_ocr'] is False and p['member_status']=='complete' and p['member_error'] is None and
            isinstance(p['member_name'],str) and type(p['member_size']) is int and p['member_size']>=0):
            index=0 if cursor is None else cur.get('index')
            parser=None if cursor is None else cur.get('parser')
            if (cursor is not None and (cur.get('mode')!='stream' or cur.get('offset')!=0)):return None
            if type(index) is int and ((nxt.get('parser')==parser and nxt.get('index')==index+1) or
                (nxt.get('parser')!=parser and nxt.get('index')==0)):
                return 'archive_member_header'
    if mode=='stream' and set(p)=={'locator','text','needs_ocr','encoding'} and p.get('needs_ocr') is False:
        match=re.fullmatch(r'text:chars:(\d+):(\d+)',loc)
        parser=nxt.get('parser') or {};text_state=parser.get('text') or {}
        if (match and match[1]==match[2] and page['done'] and parser.get('mode')=='text' and
            parser.get('done') is True and parser.get('incomplete') is False and
            parser.get('pending_visual') is False and parser.get('error_type') is None and
            text_state.get('char_offset')==text_state.get('total_chars')==int(match[1])):
            return 'supported_source_confirmed_empty'
    # Explicit empty output is produced only after a successful supported parser
    # has consumed the source; errors and unknown binary formats never reach it.
    if set(p)=={'locator','text','empty'} and p['empty'] is True and page['done']:
        if loc=='document:confirmed_empty' and mode=='stream':return 'supported_source_confirmed_empty'
        if loc in ('docx:confirmed_empty','xlsx:confirmed_empty','pptx:confirmed_empty') and mode=='office':return 'office_confirmed_empty'
        if loc in ('zip:empty','rar:empty') and mode=='archive':return 'archive_confirmed_empty'
        if (mode=='extended_archive' and nxt.get('kind') in ('tar','7z') and loc==nxt['kind']+':empty' and
            cursor is None and nxt==dict(v='attachment-reader-v1',mode='extended_archive',kind=nxt['kind'],index=1,child=None)):
            return 'archive_confirmed_empty'
    return None


def attach_reader_proof(page,cursor):
    """Internal reader output, outside the legacy evidence hash for compatibility."""
    kind=_native_kind(page,cursor)
    if kind is None:return page
    sha=page_digest(page)
    if sha!=page.get('input_sha256'):raise ContractError('structural_input_changed')
    proof=dict(revision=PROOF_REVISION,kind=kind,leaf_locator=page['parts'][0]['locator'],
        leaf_input_sha256=sha,page_input_sha256=sha,leaf_cursor=cursor,
        leaf_next_cursor=page['next_cursor'],leaf_done=page['done'],read_cursor=cursor,wrappers=[])
    if kind==XLSX_EMPTY_KIND:proof['leaf_locators']=[p['locator'] for p in page['parts']]
    return dict(page,**{PROOF_FIELD:proof})


def inherit_reader_proof(child,page,route,cursor):
    """Preserve a proved leaf through an archive/converted-office address wrapper."""
    proof=child.get(PROOF_FIELD)
    if proof is None:return page
    if (_empty_page(child) is None or _empty_page(page) is None or
        proof.get('page_input_sha256')!=page_digest(child) or
        child.get('input_sha256')!=page_digest(child) or route not in ('archive','office_pdf','office_asset','sqlite_blob')):
        raise ContractError('structural_wrapper_changed')
    if proof.get('kind')==XLSX_EMPTY_KIND:
        from material_description_text_batch import XLSX_CELL_FIELDS,CELL_XML_FIELD
        fields=(XLSX_CELL_FIELDS|{CELL_XML_FIELD})-{'locator'}
        if (not _empty_xlsx_parts(child,wrapped=True) or not _empty_xlsx_parts(page,wrapped=True)
            or len(child['parts'])!=len(page['parts'])
            or any(any(a[k]!=b[k] for k in fields) for a,b in zip(child['parts'],page['parts']))):
            raise ContractError('structural_wrapper_changed')
    sha=page_digest(page)
    if sha!=page.get('input_sha256'):raise ContractError('structural_input_changed')
    return dict(page,**{PROOF_FIELD:dict(proof,page_input_sha256=sha,read_cursor=cursor,
        wrappers=proof['wrappers']+[dict(route=route,locator=page['parts'][0]['locator'])])})


def _auto_result(page,cursor):
    p=_empty_page(page)
    if p is None or page['next_cursor']==cursor:return None
    proof=page.get(PROOF_FIELD)
    if proof is None:
        # Supports already deployed parser outputs while updating the isolated
        # reader; no broad "empty string" inference is allowed.
        page=attach_reader_proof(page,cursor);proof=page.get(PROOF_FIELD)
        if proof is None:return None
    keys={'revision','kind','leaf_locator','leaf_input_sha256','page_input_sha256',
          'leaf_cursor','leaf_next_cursor','leaf_done','read_cursor','wrappers'}
    if isinstance(proof,dict) and proof.get('kind')==XLSX_EMPTY_KIND:
        keys.add('leaf_locators')
        locators=proof.get('leaf_locators')
        if (not _empty_xlsx_parts(page,wrapped=True) or not isinstance(locators,list) or len(locators)!=len(page['parts'])
            or any(not isinstance(loc,str) or not part['locator'].endswith(loc) for part,loc in zip(page['parts'],locators))):
            raise ContractError('structural_reader_proof_invalid')
    kinds={'pdf_render_tile_confirmed_white','pdf_native_text_empty_visual_pending','pdf_page_confirmed_empty','office_native_text_empty',
           'archive_member_header','supported_source_confirmed_empty','office_confirmed_empty','archive_confirmed_empty',XLSX_EMPTY_KIND}
    if (not isinstance(proof,dict) or set(proof)!=keys or proof['revision']!=PROOF_REVISION or
        proof['kind'] not in kinds or proof['read_cursor']!=cursor or proof['page_input_sha256']!=page_digest(page) or
        proof['page_input_sha256']!=page.get('input_sha256') or
        not isinstance(proof['wrappers'],list) or not isinstance(proof['leaf_locator'],str) or
        not re.fullmatch('[0-9a-f]{64}',proof['leaf_input_sha256']) or
        not p['locator'].endswith(proof['leaf_locator'])):
        raise ContractError('structural_reader_proof_invalid')
    texts={
      XLSX_EMPTY_KIND:'В указанных ячейках XLSX парсер подтвердил отсутствие текстового и исходного значения, формулы, атрибутов формулы и вычисленного отображаемого значения. Адрес каждой ячейки учтён в охвате; исходные метаданные остаются в оригинале. Это наблюдение относится только к значениям этих ячеек; оформление, изображения, объекты и следующие визуальные этапы книги не признаны пустыми.',
      'pdf_render_tile_confirmed_white':'Только указанный визуализированный фрагмент страницы PDF проверен: все RGB-пиксели белые, текст этого фрагмента отсутствует. Остальные фрагменты страницы, её текстовый слой и отдельные исходные растровые изображения не признаны пустыми и сохраняют свои этапы обработки.',
      'pdf_native_text_empty_visual_pending':'В текстовом слое этой страницы PDF извлечённый текст отсутствует. Визуальное содержимое страницы ещё подлежит обработке следующим фрагментом; страница не признана пустой.',
      'pdf_page_confirmed_empty':'Парсер подтвердил отсутствие текста, растровых изображений, векторных рисунков, аннотаций и виджетов на этой странице PDF. Это наблюдение относится только к указанной странице.',
      'office_native_text_empty':'В этом отдельном текстовом фрагменте документа извлечённый текст отсутствует. Это не заключение об отсутствии изображений, объектов или содержания всего документа.',
      'archive_member_header':'Служебная запись об участнике архива. Содержимое участника обрабатывается отдельными последующими фрагментами; эта запись не является его описанием.',
      'supported_source_confirmed_empty':'Поддерживаемый исходник полностью прочитан парсером; извлекаемых текстовых фрагментов и ожидающих обработки изображений не обнаружено. Назначение пустого источника не установлено.',
      'office_confirmed_empty':'Парсер поддерживаемого документа не обнаружил текстовых фрагментов и доступных вложенных изображений. Назначение пустого источника не установлено.',
      'archive_confirmed_empty':'Проверенный архив не содержит файлов-участников для обработки; это не описание содержимого иных источников.'}
    return dict(description=texts[proof['kind']],uncertainties=[],coverage=page['coverage'],
        coverage_basis='server_observed_structural_fragment',scope='verified_metadata',complete=True,
        source_complete=True,completion_policy=STRUCTURAL_POLICY,processing_status='technical_fragment_recorded',
        provenance=dict(producer='server',kind=proof['kind'],model_generated=False,
            semantic_content_described=False,whole_source_complete=False,reader_proof=proof))


def record_before_claim(db,row,expected_job,page):
    """Atomically retain one server observation, without a provider attempt/slot."""
    from psycopg.types.json import Jsonb
    import uuid
    import material_description_store as store
    import material_description_attempts as attempts
    if expected_job.get('stage')!=0 or expected_job.get('stage_done') is not False:return None
    result=_auto_result(page,expected_job.get('cursor'))
    if result is None:return None
    if not store.maintenance_open(db):return dict(status='draining')
    job=store.begin(db,row)
    if canonical(job)!=canonical(expected_job):raise ContractError('description_progress_changed')
    control=attempts.control(db)
    if control['dispatch_hold']:return dict(status='provider_blocked',error_type=control['hold_reason'])
    if control['mode']=='canary':return dict(status='provider_backoff',error_type='structural_provider_canary_pending',retry_after=60)
    sha=page_digest(page)
    if sha!=page.get('input_sha256'):raise ContractError('structural_input_changed')
    key=(row['message_id'],row['version'])
    existing=db.execute("""SELECT stage,part_index,state FROM public.hermes_ext_material_description_parts
        WHERE message_id=%s AND source_version=%s AND
        ((stage=%s AND part_index=%s) OR state<>'done') FOR UPDATE""",(*key,job['stage'],job['next_part'])).fetchall()
    if existing:raise ContractError('structural_existing_attempt_requires_review')
    identity=dict(operation='structural_auto',revision=AUTO_REVISION,owner=row['owner'],peer=row['peer'],
        message_id=row['message_id'],source_version=row['version'],source_sha256=row['source_sha256'],
        stage=0,part_index=job['next_part'],cursor=job['cursor'],input_sha256=sha)
    request_id=hashlib.sha256(canonical(identity).encode()).hexdigest()
    token=uuid.uuid5(uuid.NAMESPACE_URL,'hermes_ext:server-structural:'+request_id)
    position=hashlib.sha256(canonical(dict(stage=0,part_index=job['next_part'],cursor=job['cursor'])).encode()).hexdigest()
    result['provenance'].update(operation='structural_auto',input_sha256=sha,model_calls=0,provider_attempt_created=False)
    proof=dict(operation='structural_auto',producer='server',model_calls=0,provider_attempt_created=False,
        input_sha256=sha,request_id=request_id,record_token=str(token),coverage=page['coverage'],
        next_cursor=page['next_cursor'],source_done=page['done'],source_complete=True,result=result)
    # Technical-only sources are visible blockers. A service observation cannot
    # become a final semantic description merely because it is the only leaf.
    semantic=db.execute("""SELECT EXISTS(SELECT FROM public.hermes_ext_material_description_parts
        WHERE message_id=%s AND source_version=%s AND stage=0 AND state='done'
          AND COALESCE(result->'provenance'->>'semantic_content_described','true')<>'false')""",key).fetchone()[0]
    empty_source=page['done'] and not semantic
    db.execute("""INSERT INTO public.hermes_ext_material_description_parts
        (message_id,source_version,stage,part_index,input_sha256,request_id,claim_token,state,
         claimed_until,attempts,result,next_cursor,coverage,source_done,source_complete,allow_metadata_only)
        VALUES(%s,%s,0,%s,%s,%s,%s,'done',now(),1,%s,%s,%s,%s,true,false)""",
        (*key,job['next_part'],sha,request_id,token,Jsonb(result),Jsonb(page['next_cursor']),Jsonb(page['coverage']),page['done']))
    db.execute("""INSERT INTO public.hermes_ext_material_description_reader_repair_events
        (message_id,source_version,reader_revision,position_sha256,source_sha256,original_job,reader_proof)
        VALUES(%s,%s,%s,%s,%s,%s,%s)""",
        (*key,AUTO_REVISION,position,row['source_sha256'],Jsonb(job),Jsonb(proof)))
    db.execute("""UPDATE public.hermes_ext_material_description_jobs SET cursor=%s,next_part=next_part+1,
        stage_done=%s,state=%s,error_type=%s,updated_at=now() WHERE message_id=%s AND source_version=%s""",
        (Jsonb(page['next_cursor']),page['done'],'blocked' if empty_source else 'pending',
         'source_without_semantic_content' if empty_source else None,*key))
    if empty_source:
        import material_element_exclusion
        if material_element_exclusion.finish_without_semantic(db,row,page):
            return dict(status='excluded',part_index=job['next_part'],model_calls=0,
                provider_attempt_created=False,source_complete=False,original_retained=True)
    return dict(status='blocked' if empty_source else 'structural_saved',part_index=job['next_part'],
        source_kind=result['provenance']['kind'],model_calls=0,provider_attempt_created=False,
        **({'error_type':'source_without_semantic_content'} if empty_source else {'next_step':'continue_source'}))


def main():
    import argparse,json
    parser=argparse.ArgumentParser()
    parser.add_argument('--message-id',type=int,action='append',required=True)
    parser.add_argument('--apply',action='store_true')
    args=parser.parse_args()
    result=run(args.message_id,apply=args.apply)
    print(json.dumps(result,ensure_ascii=False))
    return 0 if result['status']=='completed' else 2

if __name__=='__main__':raise SystemExit(main())
