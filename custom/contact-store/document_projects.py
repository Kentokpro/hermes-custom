"""Canonical project identity and links. No file copies, model calls or sends."""
import unicodedata
import uuid
import json

READ_ACTIONS=frozenset(('project_list','project_get','project_context'))
WRITE_ACTIONS=frozenset(('project_create','project_link_document','project_bind_topic'))
PROJECT_ACTIONS=READ_ACTIONS|WRITE_ACTIONS

def validate(r, manager, integer, text, error):
    if r['action'] not in PROJECT_ACTIONS:return r
    if not manager:raise error('project_control_chat_required')
    if r['action']=='project_create':
        r['name']=' '.join(text(r.get('name'),200).split())
        if not r['name']:raise error('project_name_required')
        r['name_key']=unicodedata.normalize('NFKC',r['name']).casefold()
        text(r['name_key'],400)
    if r['action'] in ('project_get','project_link_document','project_bind_topic'):
        try:r['project_id']=str(uuid.UUID(r.get('project_id','')))
        except (ValueError,TypeError,AttributeError):raise error('invalid_project_id') from None
    if r['action']=='project_link_document':
        try:r['document_id']=str(uuid.UUID(r.get('document_id','')))
        except (ValueError,TypeError,AttributeError):raise error('invalid_document_id') from None
    # Only the current authenticated destination may be bound. No arbitrary target_chat_id.
    if r['action'] in ('project_bind_topic','project_context'):
        r['thread_id']=integer(r.get('thread_id') or 0)
    r['limit']=integer(r.get('limit',20),1,100)
    r['offset']=integer(r.get('offset',0),0,10000000)
    return r

def projects_for_document(db,document_id):
    return [dict(project_id=str(row[0]),name=row[1]) for row in db.execute('''
      SELECT p.project_id,p.name FROM public.hermes_ext_projects p
      JOIN public.hermes_ext_project_documents l USING(project_id)
      WHERE l.document_id=%s ORDER BY p.name_key,p.project_id''',(document_id,)).fetchall()]

def auto_link(db,r,document_id):
    """A prior explicit topic binding applies to new documents in that same source."""
    db.execute('''INSERT INTO public.hermes_ext_project_documents(project_id,document_id,linked_by)
      SELECT project_id,%s,%s FROM public.hermes_ext_project_topics
      WHERE bot_key=%s AND profile=%s AND chat_id=%s AND thread_id=%s
      ON CONFLICT DO NOTHING''',(document_id,r['actor_tg_user_id'],r['bot_key'],r['profile'],r['chat_id'],r.get('thread_id') or 0))

def lock_route(db,r):
    key=json.dumps([r['bot_key'],r['profile'],r['chat_id'],r.get('thread_id') or 0],separators=(',',':'))
    db.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))',(key,))

def handle(db,r):
    action=r['action']
    if action=='project_create':
        # Conflict returns the existing identity without changing its name or provenance.
        row=db.execute('''INSERT INTO public.hermes_ext_projects(project_id,name,name_key,created_by)
          VALUES(%s,%s,%s,%s) ON CONFLICT(name_key) DO NOTHING RETURNING project_id''',
          (str(uuid.uuid4()),r['name'],r['name_key'],r['actor_tg_user_id'])).fetchone()
        created=row is not None
        row=db.execute('SELECT project_id,name FROM public.hermes_ext_projects WHERE name_key=%s',(r['name_key'],)).fetchone()
        return dict(status='ok',project_id=str(row[0]),name=row[1],created=created)
    if action in ('project_list','project_context'):
        params=[];where=''
        if action=='project_context':
            where=''' WHERE EXISTS(SELECT 1 FROM public.hermes_ext_project_topics t WHERE t.project_id=p.project_id
              AND t.bot_key=%s AND t.profile=%s AND t.chat_id=%s AND t.thread_id=%s)'''
            params=[r['bot_key'],r['profile'],r['chat_id'],r['thread_id']]
        rows=db.execute('SELECT p.project_id,p.name FROM public.hermes_ext_projects p'+where+
                        ' ORDER BY p.name_key,p.project_id LIMIT %s OFFSET %s',(*params,r['limit']+1,r['offset'])).fetchall()
        return dict(status='ok',projects=[dict(project_id=str(x[0]),name=x[1]) for x in rows[:r['limit']]],
                    next_offset=r['offset']+r['limit'] if len(rows)>r['limit'] else None)
    row=db.execute('SELECT project_id,name FROM public.hermes_ext_projects WHERE project_id=%s',(r['project_id'],)).fetchone()
    if row is None:return dict(status='project_not_found')
    result=dict(status='ok',project_id=str(row[0]),name=row[1])
    if action=='project_link_document':
        exists=db.execute('SELECT 1 FROM public.bot_documents WHERE document_id=%s AND bot_key=%s',
                          (r['document_id'],r['bot_key'])).fetchone()
        if not exists:return dict(status='missing_or_denied')
        cursor=db.execute('''INSERT INTO public.hermes_ext_project_documents(project_id,document_id,linked_by)
          VALUES(%s,%s,%s) ON CONFLICT DO NOTHING''',(r['project_id'],r['document_id'],r['actor_tg_user_id']))
        return dict(result,document_id=r['document_id'],linked=True,created=cursor.rowcount==1)
    if action=='project_bind_topic':
        lock_route(db,r)
        cursor=db.execute('''INSERT INTO public.hermes_ext_project_topics(bot_key,profile,chat_id,thread_id,project_id,linked_by)
          VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING''',
          (r['bot_key'],r['profile'],r['chat_id'],r['thread_id'],r['project_id'],r['actor_tg_user_id']))
        created=cursor.rowcount==1
        cursor=db.execute('''INSERT INTO public.hermes_ext_project_documents(project_id,document_id,linked_by)
          SELECT %s,d.document_id,%s FROM public.bot_documents d JOIN public.bot_document_versions v
          ON v.document_id=d.document_id AND v.version=d.current_version
          WHERE d.bot_key=%s AND d.profile=%s AND d.chat_id=%s AND coalesce(v.thread_id,0)=%s
          ON CONFLICT DO NOTHING''',(r['project_id'],r['actor_tg_user_id'],r['bot_key'],r['profile'],r['chat_id'],r['thread_id']))
        return dict(result,bound=True,created=created,documents_linked=cursor.rowcount,chat_id=r['chat_id'],thread_id=r['thread_id'])
    if action=='project_get':
        count=db.execute('SELECT count(*) FROM public.hermes_ext_project_documents WHERE project_id=%s',(r['project_id'],)).fetchone()[0]
        rows=db.execute('''SELECT bot_key,profile,chat_id,thread_id FROM public.hermes_ext_project_topics
          WHERE project_id=%s ORDER BY bot_key,profile,chat_id,thread_id LIMIT %s OFFSET %s''',
          (r['project_id'],r['limit']+1,r['offset'])).fetchall()
        return dict(result,document_count=count,topics=[dict(zip(('bot_key','profile','chat_id','thread_id'),x)) for x in rows[:r['limit']]],
                    next_offset=r['offset']+r['limit'] if len(rows)>r['limit'] else None)
    raise ValueError('unknown_project_action')
