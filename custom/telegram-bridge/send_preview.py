#!/usr/bin/env python3
"""Legacy preview CLI: enqueue for bot delivery, never open the owner's session."""
import asyncio
import hashlib
import json
import re
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

STATE = Path('/var/lib/hermes_ext/telegram-bridge/developer_preview_topic.json')
DSN = 'dbname=hermes_ext user=nsbridge host=/var/run/postgresql'
NOTICE = re.compile(r'\A⚠\ufe0f?[ \t]+Модель «[^»\r\n]{1,200}» нормализована в «[^»\r\n]{1,200}» для [a-zA-Z0-9_-]{1,80}\.')


async def send(args):
    import psycopg
    cfg = json.loads(STATE.read_text(encoding='utf-8'))
    if not cfg.get('preview_enabled', False):
        return {'status': 'disabled', 'sent': False}
    if int(cfg['peer_id']) != -__HC_GROUP__ or int(cfg['topic_id']) != 30:
        raise RuntimeError('unexpected_preview_destination')
    draft = args.draft.strip()
    if not draft or NOTICE.match(draft):
        raise ValueError('invalid_recipient_text')
    body = ('🧪 ПРЕДПРОСМОТР · НЕ ОТПРАВЛЕНО\nКонтакт: ' + args.contact[:120]
            + '\nНазначение: ' + args.context[:500] + '\n\nПредлагаемый ответ:\n' + draft)
    if len(body.encode('utf-16-le')) // 2 > 4096:
        raise ValueError('preview_too_long')
    request_id = getattr(args, 'request_id', None) or uuid.uuid4().hex
    if not isinstance(request_id, str) or not 1 <= len(request_id) <= 200:
        raise ValueError('invalid_request_id')
    key = 'legacy-preview-' + hashlib.sha256(request_id.encode('utf-8')).hexdigest()
    with psycopg.connect(DSN) as db:
        row = db.execute('''INSERT INTO system_alerts(alert_key,text) VALUES(%s,%s)
          ON CONFLICT(alert_key) DO NOTHING RETURNING id''', (key, body)).fetchone()
        if row is None:
            existing = db.execute('SELECT id,text FROM system_alerts WHERE alert_key=%s', (key,)).fetchone()
            if existing is None or existing[1] != body:
                raise ValueError('request_id_conflict')
            row = existing
        db.commit()
    return {'status': 'preview_queued', 'alert_id': row[0], 'request_id': request_id,
            'sent': False, 'sent_to_contact': False}


def main():
    data = json.load(sys.stdin)
    if not isinstance(data, dict) or not isinstance(data.get('draft'), str) or not data['draft'].strip():
        raise SystemExit('JSON stdin must include non-empty draft')
    args = SimpleNamespace(contact=str(data.get('contact', '')), context=str(data.get('context', '')),
                           draft=data['draft'], request_id=data.get('request_id'))
    try:
        print(json.dumps(asyncio.run(send(args)), ensure_ascii=False))
    except Exception as exc:
        print(json.dumps({'status': 'error', 'error_type': type(exc).__name__}))
        sys.exit(1)


if __name__ == '__main__':
    main()
