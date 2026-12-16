"""Hermes managing-profile interface to authorized originals. No direct DB writes."""
import json
from pathlib import Path
import sys

from materials_protocol import MaterialError, call, download

ACTORS = {__HC_ACCOUNT_A__, __HC_ACCOUNT_B__, __HC_ACCOUNT_C__, __HC_ACCOUNT_D__}
CONTROL = -__HC_GROUP__


def managing_request(request):
    actor=request.get('actor_tg_user_id')
    if actor not in ACTORS or request.get('chat_id') not in (actor,CONTROL):
        raise MaterialError('access_denied')
    if request.get('action')=='read_fragment':
        from material_description_client import managing_request as read_fragment
        return read_fragment(request)
    if request.get('action') in ('verify','read_transcript'):
        return call(request)
    if request.get('action')=='read_original':
        return download(request,Path.home()/'.cache/hermes_ext/material-originals')
    raise MaterialError('invalid_action')


def main():
    raw=sys.stdin.buffer.read(8193)
    if len(raw)>8192:
        raise MaterialError('request_too_large')
    request=json.loads(raw)
    print(json.dumps(managing_request(request),ensure_ascii=False))


if __name__=='__main__':
    try:
        main()
    except MaterialError as exc:
        print(json.dumps({'status':'error','error_type':str(exc)}))
        sys.exit(1)
    except Exception as exc:
        print(json.dumps({'status':'error','error_type':type(exc).__name__}))
        sys.exit(1)
