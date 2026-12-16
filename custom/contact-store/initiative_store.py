"""Manager-requested, address-bound previews. Never invokes Telegram or a model.

The caller supplies actor_id from its authenticated manager context, not from an
external contact's message. This module validates that claim against the current
manager allowlist; it does not authenticate an arbitrary JSON actor declaration.
The caller owns the transaction. No existing reply queue is written.
"""
import hashlib
import json
import re
import uuid
from datetime import timezone

VERSION = 'hermes_ext-initiative-1'
ACTORS = frozenset((__HC_ACCOUNT_A__,__HC_ACCOUNT_B__,__HC_ACCOUNT_C__,__HC_ACCOUNT_D__))
OWNER = __HC_ACCOUNT_A__
ACTIONS = frozenset(('contact','create','read','list','history','revise','verify','cancel','revoke'))
MAX_INPUT = 64*1024
INIT = 'public.hermes_ext_initiatives'
VERSIONS = 'public.hermes_ext_initiative_versions'
EVENTS = 'public.hermes_ext_initiative_events'
TERMINAL = frozenset(('cancelled','revoked'))


class InitiativeError(ValueError):
    pass


def integer(value, low=1, high=2**63-1):
    if type(value) is not int or not low<=value<=high:
        raise InitiativeError('invalid_integer')
    return value


def text(value, maximum, *, field):
    if not isinstance(value,str) or not value.strip() or len(value)>maximum or '\x00' in value:
        raise InitiativeError('invalid_'+field)
    return value


def digest(value):
    encoded=json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
    return hashlib.sha256(encoded.encode('utf-8')).hexdigest()


def sha(value):
    if not isinstance(value,str) or not re.fullmatch('[0-9a-f]{64}',value):
        raise InitiativeError('invalid_hash')
    return value


def validate(action,raw,actor_id):
    if type(actor_id) is not int or actor_id not in ACTORS:
        raise InitiativeError('manager_required')
    if action not in ACTIONS or not isinstance(raw,dict):
        raise InitiativeError('invalid_action_or_request')
    fields={'owner_tg_user_id','peer_tg_user_id'}
    if action!='contact' and action!='list':fields.add('request_id')
    if action in ('create','revise'):
        fields|={'instruction_ref','instruction','body','expected_snapshot_sha256'}
    if action in ('revise','cancel','revoke'):
        fields|={'expected_revision','expected_content_sha256'}
    if action in ('cancel','revoke'):fields.add('reason')
    if action in ('list','history'):fields|={'limit','offset'}
    if set(raw)-fields:
        raise InitiativeError('unknown_fields')
    r=dict(raw)
    r['owner_tg_user_id']=integer(r.get('owner_tg_user_id'))
    if r['owner_tg_user_id']!=OWNER:
        raise InitiativeError('owner_not_supported')
    if action!='list' or r.get('peer_tg_user_id') is not None:
        r['peer_tg_user_id']=integer(r.get('peer_tg_user_id'))
    if 'request_id' in fields:
        try:r['request_id']=str(uuid.UUID(r['request_id']))
        except (KeyError,ValueError,TypeError,AttributeError):raise InitiativeError('invalid_request_id') from None
    if action in ('create','revise'):
        for key,maximum in (('instruction_ref',512),('instruction',4000),('body',3000)):
            r[key]=text(r.get(key),maximum,field=key)
        r['expected_snapshot_sha256']=sha(r.get('expected_snapshot_sha256'))
    if action in ('revise','cancel','revoke'):
        r['expected_revision']=integer(r.get('expected_revision'),1,2**31-1)
        r['expected_content_sha256']=sha(r.get('expected_content_sha256'))
    if action in ('cancel','revoke'):r['reason']=text(r.get('reason'),1000,field='reason')
    if action in ('list','history'):
        r['limit']=integer(r.get('limit',20),1,100)
        r['offset']=integer(r.get('offset',0),0,10000000)
    return r


def one(cursor):
    row=cursor.fetchone()
    if row is None:return None
    if isinstance(row,dict):return row
    return dict(zip((column.name for column in cursor.description),row))


def contact_snapshot(db,r):
    row=one(db.execute('''SELECT c.id AS contact_id,c.owner_tg_user_id,c.peer_tg_user_id,
       c.display_name,c.policy,c.history_enabled,c.updated_at AS contact_updated_at,
       s.revision AS source_revision,
       (SELECT max(m.tg_message_id) FROM public.conversation_messages m
        WHERE m.owner_tg_user_id=c.owner_tg_user_id AND m.peer_tg_user_id=c.peer_tg_user_id) AS latest_message_id
       FROM public.contacts c LEFT JOIN public.dialog_source_versions s
         ON (s.owner_tg_user_id,s.peer_tg_user_id)=(c.owner_tg_user_id,c.peer_tg_user_id)
       WHERE c.owner_tg_user_id=%s AND c.peer_tg_user_id=%s''',
       (r['owner_tg_user_id'],r['peer_tg_user_id'])))
    if row is None:return None
    name=row.pop('display_name')
    row['contact_updated_at']=row['contact_updated_at'].astimezone(timezone.utc).isoformat()
    return {'snapshot':row,'snapshot_sha256':digest(row),'display_name':name,
            'enabled':row['policy']=='draft_only' and row['history_enabled'] is True}


def event(db,row,actor,kind,reason=None):
    db.execute(f'''INSERT INTO {EVENTS}(event_id,request_id,revision,actor_tg_user_id,kind,reason)
        VALUES(%s,%s,%s,%s,%s,%s)''',
        (str(uuid.uuid4()),row['request_id'],row['current_revision'],actor,kind,reason))


def stored(db,r,*,lock=False):
    return one(db.execute(f'''SELECT i.request_id,i.owner_tg_user_id,i.peer_tg_user_id,i.creation_sha256,
       i.current_revision,i.state,i.state_reason,i.created_at,i.updated_at,
       v.instruction_ref,v.instruction,v.body,v.source_snapshot,v.snapshot_sha256,v.content_sha256,
       v.created_by AS revision_actor
       FROM {INIT} i JOIN {VERSIONS} v ON (v.request_id,v.revision)=(i.request_id,i.current_revision)
       WHERE i.request_id=%s AND i.owner_tg_user_id=%s AND i.peer_tg_user_id=%s'''+
       (' FOR UPDATE OF i' if lock else ''),
       (r['request_id'],r['owner_tg_user_id'],r['peer_tg_user_id'])))


def version_content(row):
    return dict(request_id=str(row['request_id']),owner_tg_user_id=row['owner_tg_user_id'],
                peer_tg_user_id=row['peer_tg_user_id'],revision=row['current_revision'],
                instruction_ref=row['instruction_ref'],instruction=row['instruction'],body=row['body'],
                snapshot_sha256=row['snapshot_sha256'],actor_id=row['revision_actor'])


def observed(row,snapshot):
    if digest(row['source_snapshot'])!=row['snapshot_sha256'] or digest(version_content(row))!=row['content_sha256']:
        return 'integrity_error','stored_revision_hash_mismatch'
    if row['state'] in TERMINAL:return row['state'],row['state_reason']
    if snapshot is None or not snapshot['enabled']:return 'stale','contact_disabled_or_missing'
    if snapshot['snapshot_sha256']!=row['snapshot_sha256']:return 'stale','contact_or_sources_changed'
    if row['state']=='stale':return 'stale',row['state_reason']
    return 'prepared',None


def preview(db,row):
    if row is None:return {'status':'missing','external_delivery_enabled':False}
    current=contact_snapshot(db,row)
    status,reason=observed(row,current)
    result=dict(status=status,stored_status=row['state'],request_id=str(row['request_id']),
                owner_tg_user_id=row['owner_tg_user_id'],peer_tg_user_id=row['peer_tg_user_id'],
                revision=row['current_revision'],content_sha256=row['content_sha256'],reason=reason,
                external_delivery_enabled=False,authorization_required_for_external_delivery=True,
                created_at=row['created_at'].isoformat(),updated_at=row['updated_at'].isoformat())
    if status=='integrity_error':return result
    result.update(instruction_ref=row['instruction_ref'],instruction=row['instruction'],body=row['body'],
                  display_name=current['display_name'] if current else None,
                  snapshot_sha256=row['snapshot_sha256'],current_snapshot_sha256=current['snapshot_sha256'] if current else None)
    return result


def add_version(db,r,actor,snapshot,revision):
    from psycopg.types.json import Jsonb
    item=dict(r,current_revision=revision,revision_actor=actor,snapshot_sha256=snapshot['snapshot_sha256'])
    content_sha=digest(version_content(item))
    db.execute(f'''INSERT INTO {VERSIONS}(request_id,revision,instruction_ref,instruction,body,
        source_snapshot,snapshot_sha256,content_sha256,created_by) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
        (r['request_id'],revision,r['instruction_ref'],r['instruction'],r['body'],
         Jsonb(snapshot['snapshot']),snapshot['snapshot_sha256'],content_sha,actor))


def create(db,r,actor):
    original_sha=digest(dict(r,actor_id=actor))
    existing=one(db.execute(f'SELECT owner_tg_user_id,peer_tg_user_id,creation_sha256 FROM {INIT} WHERE request_id=%s',
                            (r['request_id'],)))
    if existing:
        if existing['creation_sha256']!=original_sha:return {'status':'request_id_conflict','external_delivery_enabled':False}
        return preview(db,stored(db,r))
    snapshot=contact_snapshot(db,r)
    if snapshot is None or not snapshot['enabled']:return {'status':'contact_not_enabled','external_delivery_enabled':False}
    if snapshot['snapshot_sha256']!=r['expected_snapshot_sha256']:
        return {'status':'snapshot_changed','external_delivery_enabled':False}
    inserted=db.execute(f'''INSERT INTO {INIT}(request_id,owner_tg_user_id,peer_tg_user_id,created_by,creation_sha256)
        VALUES(%s,%s,%s,%s,%s) ON CONFLICT(request_id) DO NOTHING RETURNING request_id''',
        (r['request_id'],r['owner_tg_user_id'],r['peer_tg_user_id'],actor,original_sha)).fetchone()
    if not inserted:
        return create(db,r,actor)  # Conflicting INSERT has completed; never overwrites it.
    add_version(db,r,actor,snapshot,1)
    row=stored(db,r)
    event(db,row,actor,'created')
    return preview(db,row)


def handle(db,action,raw,*,actor_id):
    r=validate(action,raw,actor_id)
    if action=='contact':
        snapshot=contact_snapshot(db,r)
        if snapshot is None:return {'status':'missing','external_delivery_enabled':False}
        return dict(status='ok' if snapshot['enabled'] else 'contact_not_enabled',
                    **snapshot,external_delivery_enabled=False)
    if action=='create':return create(db,r,actor_id)
    if action=='list':
        query=f'SELECT request_id,owner_tg_user_id,peer_tg_user_id FROM {INIT} WHERE owner_tg_user_id=%s'
        params=[r['owner_tg_user_id']]
        if r.get('peer_tg_user_id') is not None:query+=' AND peer_tg_user_id=%s';params.append(r['peer_tg_user_id'])
        cursor=db.execute(query+' ORDER BY created_at DESC,request_id DESC LIMIT %s OFFSET %s',
                          (*params,r['limit']+1,r['offset']))
        keys=[]
        while row:=one(cursor):keys.append(row)
        return {'status':'ok','initiatives':[preview(db,stored(db,key)) for key in keys[:r['limit']]],
                'next_offset':r['offset']+r['limit'] if len(keys)>r['limit'] else None,
                'external_delivery_enabled':False}
    row=stored(db,r,lock=action not in ('read','history'))
    if row is None:return {'status':'missing','external_delivery_enabled':False}
    if action=='read':return preview(db,row)
    if action=='history':
        cursor=db.execute(f'''SELECT revision,instruction_ref,instruction,body,snapshot_sha256,
            content_sha256,created_by,created_at FROM {VERSIONS} WHERE request_id=%s
            ORDER BY revision DESC LIMIT %s OFFSET %s''',(r['request_id'],r['limit']+1,r['offset']))
        versions=[]
        while item:=one(cursor):versions.append(item)
        for item in versions[:r['limit']]:
            item['created_at']=item['created_at'].isoformat()
            events=db.execute(f'''SELECT actor_tg_user_id,kind,reason,created_at FROM {EVENTS}
                WHERE request_id=%s AND revision=%s ORDER BY created_at,event_id''',(r['request_id'],item['revision']))
            item['events']=[]
            while recorded:=one(events):
                recorded['created_at']=recorded['created_at'].isoformat();item['events'].append(recorded)
        return {'status':'ok','request_id':r['request_id'],'versions':versions[:r['limit']],
                'next_offset':r['offset']+r['limit'] if len(versions)>r['limit'] else None,
                'external_delivery_enabled':False}
    status,reason=observed(row,contact_snapshot(db,r))
    if status=='integrity_error':return preview(db,row)
    if action=='verify':
        if status=='stale' and row['state']=='prepared':
            db.execute(f"UPDATE {INIT} SET state='stale',state_reason=%s,updated_at=now(),last_checked_at=now() WHERE request_id=%s",(reason,r['request_id']))
            event(db,row,actor_id,'stale',reason)
        else:db.execute(f'UPDATE {INIT} SET last_checked_at=now() WHERE request_id=%s',(r['request_id'],))
        return preview(db,stored(db,r))
    if row['current_revision']!=r['expected_revision'] or row['content_sha256']!=r['expected_content_sha256']:
        return {'status':'revision_conflict','request_id':r['request_id'],'external_delivery_enabled':False}
    if row['state'] in TERMINAL:
        if action in ('cancel','revoke') and row['state']=={'cancel':'cancelled','revoke':'revoked'}[action]:
            return preview(db,row)
        return {'status':'terminal','request_id':r['request_id'],'external_delivery_enabled':False}
    if action in ('cancel','revoke'):
        target={'cancel':'cancelled','revoke':'revoked'}[action]
        db.execute(f'UPDATE {INIT} SET state=%s,state_reason=%s,updated_at=now() WHERE request_id=%s',
                   (target,r['reason'],r['request_id']))
        event(db,row,actor_id,target,r['reason'])
    elif action=='revise':
        snapshot=contact_snapshot(db,r)
        if snapshot is None or not snapshot['enabled']:return {'status':'contact_not_enabled','external_delivery_enabled':False}
        if snapshot['snapshot_sha256']!=r['expected_snapshot_sha256']:
            return {'status':'snapshot_changed','external_delivery_enabled':False}
        revision=row['current_revision']+1
        add_version(db,r,actor_id,snapshot,revision)
        db.execute(f"UPDATE {INIT} SET current_revision=%s,state='prepared',state_reason=NULL,updated_at=now() WHERE request_id=%s",(revision,r['request_id']))
        event(db,dict(row,current_revision=revision),actor_id,'revised')
    return preview(db,stored(db,r))
