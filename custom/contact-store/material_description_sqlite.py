"""Read-only SQLite rows and independently covered BLOB children.

Source SQL, views, generated columns and virtual tables never execute. Scalar
values remain ordinary row evidence. Every nonempty BLOB has its own cursor and
normal reader; unrecognized binary may use the same verified exclusion policy.
"""
from __future__ import annotations
import hashlib,json,math,sqlite3,tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote
from material_description_contract import ContractError
MAX_TABLES=5000
MAX_CELL_BYTES=16*1024*1024

def _q(value):
    return '"'+str(value).replace('"','""')+'"'

@contextmanager
def connection(path):
    uri='file:'+quote(str(Path(path).resolve()),safe='/')+'?mode=ro&immutable=1'
    try:
        db=sqlite3.connect(uri,uri=True,timeout=3)
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA trusted_schema=OFF')
        db.enable_load_extension(False)
        yield db
    except sqlite3.DatabaseError as exc:
        raise ContractError('sqlite_read_failed') from exc
    finally:
        if 'db' in locals():db.close()

def _row(db,table,number):
    name,definition=table[1],table[3]
    extended=db.execute('PRAGMA table_xinfo('+_q(name)+')').fetchall()
    if any(c[6]!=0 for c in extended):raise ContractError('sqlite_generated_column_requires_adapter')
    columns=[c[:6] for c in extended];names=[c[1] for c in columns]
    if not names:raise ContractError('sqlite_schema_invalid')
    without_rowid='WITHOUT ROWID' in (definition or '').upper()
    primary=[c[1] for c in sorted(columns,key=lambda c:c[5] or 100000) if c[5]]
    hidden=next((n for n in ('_rowid_','rowid','oid') if n.lower() not in {c.lower() for c in names}),None)
    order=','.join(_q(c) for c in primary) if without_rowid else hidden or ','.join(_q(c) for c in (primary or names))
    if not order:raise ContractError('sqlite_primary_key_missing')
    lengths=db.execute('SELECT '+','.join('length('+_q(c)+')' for c in names)+' FROM '+_q(name)+' ORDER BY '+order+' LIMIT 1 OFFSET ?',(number,)).fetchone()
    if lengths is None:return names,None,False
    if sum(n for n in lengths if isinstance(n,int))>MAX_CELL_BYTES:
        raise ContractError('sqlite_cell_requires_streaming')
    values=db.execute('SELECT '+','.join(_q(c) for c in names)+' FROM '+_q(name)+' ORDER BY '+order+' LIMIT 1 OFFSET ?',(number,)).fetchone()
    more=db.execute('SELECT 1 FROM '+_q(name)+' ORDER BY '+order+' LIMIT 1 OFFSET ?',(number+1,)).fetchone() is not None
    return names,values,more

def _blob_page(names,values,index,number,table_name,more,last_table,cursor,reader,depth):
    import material_description_formats as formats
    if depth>=formats.MAX_DEPTH:raise ContractError('archive_depth_limit')
    blobs=[(i,n,v) for i,(n,v) in enumerate(zip(names,values)) if isinstance(v,bytes) and v]
    position=reader._position(cursor,'blob_index')
    if position>=len(blobs) or reader._position(cursor,'offset')!=0:
        raise ContractError('reader_cursor_invalid')
    ci,column,value=blobs[position];child_cursor=cursor.get('child')
    with tempfile.TemporaryDirectory(prefix='hermes_ext-sqlite-blob-') as temp:
        child=Path(temp)/'cell.bin';child.write_bytes(value)
        formats.pin_derived_identity(child,child_cursor)
        child_row=dict(kind='document',file_name='cell.bin',mime_type='',status='pending',method='')
        evidence=reader.read_page(child_row,child,child_cursor,_archive_depth=depth+1)
    prefix=f'sqlite:table:{index}:row:{number}:column:{ci}'
    parts=[dict(p,locator=prefix+'/'+p['locator'],source_locator=prefix,
        table_name=table_name,row_index=number,column_index=ci,column_name=column,
        sqlite_blob=True) for p in evidence['parts']]
    state=dict(v=reader.READER,mode='sqlite',phase='blobs',table=index,row=number,
        offset=0,blob_index=position,child=evidence['next_cursor'])
    done=False
    if evidence['done']:
        if position+1<len(blobs):state.update(blob_index=position+1,child=None)
        else:
            state=dict(v=reader.READER,mode='sqlite',phase='rows',table=index,row=number+1,offset=0)
            done=last_table and not more
    page=reader._page(parts,state,done,complete=evidence['source_complete'],
        image_url=evidence.get('image_url'),metadata=evidence.get('allow_metadata_only',False))
    return reader._inherit_structural(evidence,page,'sqlite_blob',cursor)

def sqlite_page(row,path,cursor,reader,depth=0):
    if cursor and cursor.get('mode')!='sqlite':raise ContractError('reader_cursor_mode_changed')
    phase='schema' if cursor is None else cursor.get('phase')
    index=reader._position(cursor,'table');number=reader._position(cursor,'row')
    offset=reader._position(cursor,'offset')
    with connection(path) as db:
        objects=db.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name COLLATE BINARY LIMIT 5001").fetchall()
        if len(objects)>MAX_TABLES:raise ContractError('sqlite_object_limit')
        tables=[x for x in objects if x[0]=='table']
        if sqlite3.sqlite_version_info<(3,37,0):raise ContractError('sqlite_reader_version_unsupported')
        if any(item[2] in ('virtual','shadow') for item in db.execute('PRAGMA table_list').fetchall()):
            raise ContractError('sqlite_virtual_table_requires_adapter')
        if any((x[3] or '').lstrip().upper().startswith('CREATE VIRTUAL TABLE') for x in tables):
            raise ContractError('sqlite_virtual_table_requires_adapter')
        state=dict(v=reader.READER,mode='sqlite',phase=phase,table=index,row=number,offset=0)
        if phase=='schema':
            if index or number:raise ContractError('reader_cursor_invalid')
            text=json.dumps([dict(type=t,name=n,table=tbl,definition=sql) for t,n,tbl,sql in objects],ensure_ascii=False)
            part,(done_part,next_offset)=reader._parts_page([dict(locator='sqlite:schema',text=text)],0,offset)
            if not done_part:state['offset']=next_offset
            else:state.update(phase='rows',table=0,row=0,offset=0)
            return reader._page([part],state,bool(done_part and not tables))
        if phase not in ('rows','blobs') or index>=len(tables):raise ContractError('reader_cursor_invalid')
        while index<len(tables):
            name=tables[index][1];names,values,more=_row(db,tables[index],number)
            if values is None:
                if offset or phase=='blobs':raise ContractError('reader_cursor_invalid')
                index+=1;number=0
                continue
            last_table=index+1==len(tables)
            if phase=='blobs':
                return _blob_page(names,values,index,number,name,more,last_table,cursor,reader,depth)
            encoded={};has_blobs=False
            for column,value in zip(names,values):
                if isinstance(value,bytes):
                    encoded[column]=dict(kind='binary_blob',size_bytes=len(value),
                        sha256=hashlib.sha256(value).hexdigest(),content_interpreted=not bool(value),
                        processing_status='pending_child_reader' if value else 'verified_empty_value')
                    has_blobs=has_blobs or bool(value)
                elif isinstance(value,float) and not math.isfinite(value):
                    encoded[column]=dict(kind='nonfinite_real',value=repr(value))
                else:encoded[column]=value
            text=json.dumps(encoded,ensure_ascii=False,allow_nan=False)
            part,(done_part,next_offset)=reader._parts_page([dict(
                locator=f'sqlite:table:{index}:row:{number}',text=text,table_name=name,
                row_index=number,limitations=['Nonempty BLOB cells are covered by subsequent child fragments.'] if has_blobs else [])],0,offset)
            if not done_part:state.update(table=index,row=number,offset=next_offset)
            elif has_blobs:state.update(phase='blobs',table=index,row=number,offset=0,blob_index=0,child=None)
            else:state.update(table=index,row=number+1,offset=0)
            # This scalar fragment is complete; final source coverage remains
            # pending until each nonempty BLOB child reaches a terminal state.
            return reader._page([part],state,bool(done_part and not has_blobs and last_table and not more))
        return reader._page([dict(locator='sqlite:empty_tables',text='Remaining SQLite tables contain no rows.')],
            dict(v=reader.READER,mode='sqlite',phase='rows',table=len(tables),row=0,offset=0),True)
