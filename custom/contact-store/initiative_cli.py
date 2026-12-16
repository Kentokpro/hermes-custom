#!/usr/bin/env python3
"""Local initiative previews for authenticated HermesExt managers; no delivery.

JSON input contains explicit manager instruction and draft text. --actor must be
provided by the trusted caller from authenticated context, never copied from an
external message. Linux hermes remains the OS trust boundary of this CLI.
"""
import argparse
import json
import sys
from initiative_store import ACTIONS, MAX_INPUT, InitiativeError, handle, validate

DSN='dbname=hermes_ext user=hermes host=/var/run/postgresql connect_timeout=5'


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=sorted(ACTIONS))
    parser.add_argument('--actor',type=int,required=True)
    args=parser.parse_args()
    try:
        data=sys.stdin.buffer.read(MAX_INPUT+1)
        if len(data)>MAX_INPUT:raise InitiativeError('input_too_large')
        request=json.loads(data)
        validate(args.action,request,args.actor)
        import psycopg
        with psycopg.connect(DSN,options='-c statement_timeout=10000 -c lock_timeout=3000') as db:
            # One transaction snapshot for policy/source reads and writes; repeat
            # conflicts are surfaced to the caller, never retried as new intents.
            db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            result=handle(db,args.action,request,actor_id=args.actor)
        print(json.dumps(result,ensure_ascii=False,default=str));return 0
    except InitiativeError as exc:code=str(exc)
    except (ValueError,UnicodeError,RecursionError):code='invalid_json'
    except Exception:code='initiative_store_unavailable'
    print(json.dumps({'status':'error','error_type':code,'external_delivery_enabled':False}));return 1


if __name__=='__main__':raise SystemExit(main())
