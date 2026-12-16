"""Reassess a saved secondary response without another provider request.

This maintenance command preserves every historical receipt and attempt. Its
optional publication uses the ordinary worker publication path, with current
permissions and result checks. It never runs a contact-processing loop.
"""
from __future__ import annotations

import argparse
import json
import uuid

from .cli import connection
from .policy import guard
from .recovery_store import FamilyStore
from .store import StoreError
from .worker import Engine, _plain


def run(db,family_id,receipt_id,*,reason,apply=False,publish_saved=False,engine=None):
    if publish_saved and not apply:
        raise StoreError('secondary_reassessment_publication_requires_apply')
    family=FamilyStore(db).get(family_id)
    if not family or family['kind']!='secondary':
        raise StoreError('secondary_reassessment_family_missing')
    owner,peer=family['owner_tg_user_id'],family['peer_tg_user_id']
    engine=engine or Engine()
    guard(db,owner,peer,'secondary',config=engine.configuration())
    key=f'nscontact:{owner}:{peer}'
    locked=db.execute('SELECT pg_try_advisory_lock(hashtextextended(%s,0)) AS acquired',
                      (key,)).fetchone()['acquired']
    if not locked:
        return {'status':'contact_executor_busy','family_id':str(family_id),
                'production_changes':False,'model_calls':0,'telegram_calls':0}
    try:
        fs=FamilyStore(db)
        result=fs.reassess_secondary_receipt(family_id,receipt_id,reason=reason,apply=apply)
        if apply and publish_saved and result['status']!='already_published':
            publication=engine.publish_family_candidate(db,family_id)
            result['publication']=publication
        current=fs.get(family_id)
        result.update(family_state=current['state'],result_view_id=current['result_view_id'],
            attempts_used=current['used_slots'],model_calls=0,telegram_calls=0,
            runtime=__file__,next='regular_memory_worker_continues' if current['state']=='published'
                else 'regular_memory_worker_checks_saved_candidate' if current['state']=='candidate'
                else 'review_reported_status')
        return result
    finally:
        db.execute('SELECT pg_advisory_unlock(hashtextextended(%s,0))',(key,))


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--family',required=True,type=uuid.UUID)
    parser.add_argument('--receipt',required=True,type=uuid.UUID)
    parser.add_argument('--reason',required=True)
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--publish-saved',action='store_true')
    args=parser.parse_args(argv)
    try:
        # Even preview takes short row locks to inspect one coherent family.
        # The reassessment API's preview path performs no INSERT or UPDATE.
        with connection(readonly=False) as db:
            result=run(db,str(args.family),str(args.receipt),reason=args.reason,
                       apply=args.apply,publish_saved=args.publish_saved)
        print(json.dumps(_plain(result),ensure_ascii=False,sort_keys=True))
        if args.apply:
            return 0 if result.get('family_state') in ('candidate','published') else 3
        return 0
    except Exception as exc:
        # Neither provider text nor SQL statements are suitable for CLI logs.
        code=getattr(exc,'code',None)
        if code is None:
            import re
            message=str(exc)
            code=message if re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}',message) else type(exc).__name__
        print(json.dumps({'status':'error','code':code,'model_calls':0,'telegram_calls':0},sort_keys=True))
        return 2


if __name__=='__main__':
    raise SystemExit(main())
