"""Durable developer notices through the existing bot; never uses an owner session.

A claim is committed BEFORE each send. A lost/ambiguous response remains uncertain
and is not automatically retried. Only a proven Telegram 429 schedules a retry.
"""
import argparse
import json
import logging
import os
import re
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

DESTINATION = -__HC_GROUP__
TOPIC = 30
COMPRESSION_ALERT = re.compile(r"nscontact-compression-exhausted-v1:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")
ROUTE_VERSION = 'hermes_ext-compression-general-v1'
DSN = 'dbname=hermes_ext user=hermes host=/var/run/postgresql'
LOCK = 730303019
LOG = logging.getLogger('hermes_ext-bot-notifications')


class DeliveryUncertain(RuntimeError):
    pass


class DeliveryRejected(RuntimeError):
    pass


class RateLimited(RuntimeError):
    def __init__(self, seconds):
        self.seconds = max(1, min(int(seconds), 86400))
        super().__init__('bot_rate_limited')


def read_bot_token(home=None):
    """Read the existing owner's bot secret; no new secret copy or permissions."""
    token = os.environ.get('TELEGRAM_BOT_TOKEN', '').strip()
    if not token:
        root = Path(home) if home is not None else Path(os.environ.get('HERMES_HOME', str(Path.home() / '.hermes')))
        for line in (root / '.env').read_text(encoding='utf-8').splitlines():
            match = re.fullmatch(r'\s*(?:export\s+)?TELEGRAM_BOT_TOKEN\s*=\s*(.*?)\s*', line)
            if match:
                token = match[1]
                if len(token) >= 2 and token[0] == token[-1] and token[0] in ('"', "'"):
                    token = token[1:-1]
                break
    if not re.fullmatch(r'[0-9]+:[A-Za-z0-9_-]+', token):
        raise RuntimeError('bot_token_missing_or_invalid')
    return token


def preflight(home=None):
    read_bot_token(home)
    return {'bot_token_present': True, 'chat_id': DESTINATION, 'topic_id': TOPIC,
            'transport': 'bot_api', 'network_calls': 0,
            'route_version': ROUTE_VERSION, 'compression_exhaustion_topic': 'General'}


class BotSender:
    def __init__(self, token, opener=urlopen):
        self._token = token
        self._opener = opener
        self.not_before = 0.0

    def send(self, text, *, general=False):
        if not isinstance(text, str) or not text.strip() or len(text.encode('utf-16-le')) // 2 > 4096:
            raise DeliveryRejected('bot_text_invalid_or_too_long')
        # Explicit destination and plain text: no arbitrary recipient or parse-mode
        # supplied by an untrusted message, document or model output.
        if type(general) is not bool:
            raise DeliveryRejected('bot_destination_mode_invalid')
        # Telegram General uses an ordinary forum-supergroup send, without
        # message_thread_id. Never accept an arbitrary destination from a job.
        payload = {'chat_id': DESTINATION, 'text': text,
                   'link_preview_options': {'is_disabled': True}}
        if not general:
            payload['message_thread_id'] = TOPIC
        request = Request('https://api.telegram.org/bot' + self._token + '/sendMessage',
                          data=json.dumps(payload).encode('utf-8'),
                          headers={'Content-Type': 'application/json'}, method='POST')
        try:
            with self._opener(request, timeout=15) as response:
                raw = response.read(65536)
        except HTTPError as exc:
            try:
                answer = json.loads(exc.read(65536))
            except Exception:
                raise DeliveryUncertain('bot_http_unreadable') from None
            if exc.code == 429 and answer.get('ok') is False and answer.get('error_code') == 429:
                retry = RateLimited(answer.get('parameters', {}).get('retry_after', 60))
                self.not_before = time.monotonic() + retry.seconds + 1
                raise retry from None
            if answer.get('ok') is False and 400 <= exc.code < 500:
                raise DeliveryRejected('bot_rejected_' + str(exc.code)) from None
            raise DeliveryUncertain('bot_http_uncertain') from None
        except Exception:
            # Never log the urllib exception: its URL contains the bot token.
            raise DeliveryUncertain('bot_transport_uncertain') from None
        try:
            answer = json.loads(raw)
            if answer.get('ok') is False:
                if answer.get('error_code') == 429:
                    retry = RateLimited(answer.get('parameters', {}).get('retry_after', 60))
                    self.not_before = time.monotonic() + retry.seconds + 1
                    raise retry
                raise DeliveryRejected('bot_rejected')
            result = answer['result']
            if answer.get('ok') is not True or result['chat']['id'] != DESTINATION:
                raise ValueError('wrong_destination')
            thread = result.get('message_thread_id')
            if general:
                # Accept an omitted thread or the canonical General ID 1.
                # A response naming another topic is not verified success.
                if thread is not None and (type(thread) is not int or thread != 1):
                    raise ValueError('wrong_general_topic')
            elif thread != TOPIC:
                raise ValueError('wrong_topic')
            message_id = result['message_id']
            if isinstance(message_id, bool) or not isinstance(message_id, int) or message_id <= 0:
                raise ValueError('bad_message_id')
            return message_id
        except (RateLimited, DeliveryRejected):
            raise
        except Exception:
            raise DeliveryUncertain('bot_response_uncertain') from None


def alert_text(db, key, body):
    """Explain known alert classes without exposing personal message contents."""
    if key.startswith('legacy-preview-'):
        return body  # CLI already validates the full Bot API plain-text length.
    stt = re.fullmatch(r'STT: сообщение БД (\d+): ([\w]+)\. Требуется проверка\.', body)
    if stt:
        message_id, reason = int(stt[1]), stt[2]
        row = db.execute("""SELECT ct.display_name,m.peer_tg_user_id,m.tg_message_id,m.media_type
          FROM conversation_messages m LEFT JOIN contacts ct
          ON ct.owner_tg_user_id=m.owner_tg_user_id AND ct.peer_tg_user_id=m.peer_tg_user_id
          WHERE m.id=%s""", (message_id,)).fetchone()
        identity = ('Контакт: ' + str(row[0] or row[1]) + '; Telegram ID: ' + str(row[2]) + '.\n') if row else ''
        if reason == 'no_audio_stream' and row and row[3] in ('video', 'video_note'):
            description = 'В видео нет аудиодорожки. Распознавание речи не требуется; запись сообщения сохранена.'
        elif reason == 'empty_transcript':
            description = 'Распознавание вернуло пустой текст. Это не доказывает отсутствие речи; нужна выборочная проверка записи.'
        elif reason == 'media_too_large':
            description = 'Предыдущая обработка была пропущена из-за прежнего предела 500 MiB. Этот предел отменён; требуется проверить результат повторной обработки. Запись сообщения сохранена.'
        elif reason == 'storage_reserve':
            description = 'Обработка ожидает свободного места на сервере. Это фактическая нехватка диска, а не ограничение размера исходника. Требуется проверить хранилище; готовые сегменты сохранены.'
        else:
            description = 'Распознавание не завершено. Причина: ' + reason + '. Требуется проверка состояния обработки.'
        return 'HermesExt · распознавание\n' + identity + description + '\nЗапись БД: ' + str(message_id)
    wait = re.fullmatch(r'Задание (\d+) ожидает данные: (.+)', body)
    if wait:
        reason = wait[2]
        explanation = {'waiting_compaction': 'ожидает готового сжатого контекста; при остановленном сжатии ожидание сохраняется',
                       'waiting_stt': 'ожидает транскрипции голосового или видео',
                       'waiting_media_extraction': 'ожидает извлечения содержимого вложения',
                       'stt_failed': 'заблокировано ошибкой распознавания; требуется проверка',
                       'source_revision_missing': 'не найдена версия источника; требуется проверка'}.get(reason, reason)
        return 'HermesExt · ожидание\nЗадание ' + wait[1] + ': ' + explanation + '.\nЭто состояние очереди, а не результат диагностики.'
    large = re.fullmatch(r'Файл превышает 500 МБ: контакт (\d+), Telegram message ID (\d+), размер (\d+) байт\. Автоматическая обработка файла пропущена\.', body)
    if large:
        peer, message_id, size = map(int, large.groups())
        row = db.execute('''SELECT ct.display_name,m.media_type,a.file_name FROM contacts ct
          LEFT JOIN conversation_messages m ON m.owner_tg_user_id=ct.owner_tg_user_id
            AND m.peer_tg_user_id=ct.peer_tg_user_id AND m.tg_message_id=%s
          LEFT JOIN LATERAL (SELECT file_name FROM hermes_ext_contact_materials WHERE message_id=m.id
            ORDER BY version DESC LIMIT 1) a ON true
          WHERE ct.owner_tg_user_id=__HC_ACCOUNT_A__ AND ct.peer_tg_user_id=%s''', (message_id, peer)).fetchone()
        name = str(row[0]) if row else str(peer)
        kind = row[1] if row else None
        filename = str(row[2])[:180] if row and row[2] else 'имя не сохранено'
        media_label = {'video': 'видео', 'video_note': 'видеосообщение', 'audio': 'аудио',
                       'voice': 'голосовое', 'document': 'документ', 'photo': 'изображение'}.get(kind, 'тип не установлен')
        outcome = ('Для видео требуется транскрипция аудиодорожки.'
                   if kind in ('video', 'video_note') else 'Требуется извлечение содержимого файла.')
        return ('HermesExt · прежний пропуск обработки\nКонтакт: ' + name + '; Telegram ID: ' + str(message_id)
                + '.\nТип: ' + media_label + '; файл: ' + filename
                + '.\nРазмер: ' + str(size) + ' байт. Прежний предел 500 MiB отменён.'
                + '\nЭто уведомление о предыдущей попытке. Проверьте результат повторной обработки. ' + outcome)
    return 'HermesExt · уведомление\n' + body[:3000]


def preview_text(candidate_id, name, body):
    # Fail closed if an old uncleaned final body is encountered.
    from draft_result import recipient_text
    clean = recipient_text(body)
    return ('ПРЕДПРОСМОТР · НЕ ОТПРАВЛЕНО\nКонтакт: ' + str(name or '')[:120]
            + '\nЗадание HermesExt: ' + str(candidate_id) + '\n\nПредлагаемый ответ:\n' + clean)


def send_claim(db, sender, kind, row_id, text, *, general=False):
    """The caller already committed the uncertain/failed claim."""
    try:
        message_id = sender.send(text, general=True) if general else sender.send(text)
    except RateLimited as exc:
        if kind == 'alert':
            db.execute("UPDATE system_alerts SET state='pending',notification_retry_after=now()+(%s * interval '1 second'),notification_error_type='bot_rate_limited' WHERE id=%s AND state='uncertain'", (exc.seconds + 1, row_id))
        else:
            db.execute("UPDATE reply_drafts SET delivery_state='pending',preview_verified_at=NULL,preview_retry_after=now()+(%s * interval '1 second'),preview_error_type='bot_rate_limited' WHERE id=%s AND delivery_state='failed'", (exc.seconds + 1, row_id))
        db.commit()
        return 'rate_limited'
    except (DeliveryRejected, DeliveryUncertain) as exc:
        error = str(exc)  # Only our bounded constant error codes, never SDK exception URLs.
        if kind == 'alert':
            db.execute("UPDATE system_alerts SET notification_error_type=%s WHERE id=%s AND state='uncertain'", (error, row_id))
        else:
            db.execute("UPDATE reply_drafts SET preview_error_type=%s WHERE id=%s AND delivery_state='failed'", (error, row_id))
        db.commit()
        LOG.warning('Notification unresolved kind=%s id=%s reason=%s; no automatic retry', kind, row_id, error)
        return 'unresolved'
    if kind == 'alert':
        db.execute("UPDATE system_alerts SET state='delivered',telegram_message_id=%s,notification_error_type=NULL WHERE id=%s AND state='uncertain'", (message_id, row_id))
    else:
        db.execute("UPDATE reply_drafts SET delivery_state='delivered',preview_message_id=%s,delivered_at=now(),preview_error_type=NULL WHERE id=%s AND delivery_state='failed'", (message_id, row_id))
    db.commit()
    LOG.info('Bot notification delivered kind=%s id=%s message_id=%s', kind, row_id, message_id)
    return 'delivered'


def cycle(db, sender):
    if getattr(sender, 'not_before', 0) > time.monotonic():
        return
    alerts = db.execute("SELECT id,alert_key,text FROM system_alerts WHERE state='pending' AND (notification_retry_after IS NULL OR notification_retry_after<=now()) ORDER BY id LIMIT 5").fetchall()
    for row_id, key, body in alerts:
        text = alert_text(db, key, body)
        claimed = db.execute("UPDATE system_alerts SET state='uncertain',notification_error_type='bot_delivery_in_progress' WHERE id=%s AND state='pending' RETURNING id", (row_id,)).fetchone()
        db.commit()
        general = COMPRESSION_ALERT.fullmatch(key) is not None
        if claimed and send_claim(db, sender, 'alert', row_id, text, general=general) == 'rate_limited':
            return
    previews = db.execute("""SELECT d.id,c.id,ct.display_name,d.body FROM reply_drafts d
      JOIN reply_candidates c ON c.id=d.candidate_id
      JOIN contacts ct ON ct.owner_tg_user_id=c.owner_tg_user_id AND ct.peer_tg_user_id=c.peer_tg_user_id
      WHERE d.delivery_state='pending' AND c.state='drafted'
        AND d.preview_verified_at>now()-interval '90 seconds'
        AND (d.preview_retry_after IS NULL OR d.preview_retry_after<=now())
        AND c.created_at>now()-interval '24 hours' AND ct.policy='draft_only' AND ct.history_enabled
        AND NOT EXISTS(SELECT 1 FROM conversation_messages m WHERE m.owner_tg_user_id=c.owner_tg_user_id
          AND m.peer_tg_user_id=c.peer_tg_user_id AND m.tg_message_id>c.trigger_tg_message_id)
      ORDER BY d.id LIMIT 3""").fetchall()
    for row_id, candidate_id, name, body in previews:
        try:
            text = preview_text(candidate_id, name, body)
        except ValueError:
            db.execute("UPDATE reply_drafts SET delivery_state='failed',preview_error_type='invalid_recipient_text' WHERE id=%s AND delivery_state='pending'", (row_id,))
            db.commit()
            continue
        claimed = db.execute("""UPDATE reply_drafts d SET delivery_state='failed',preview_error_type='bot_delivery_in_progress'
          WHERE d.id=%s AND d.delivery_state='pending' AND d.body=%s
            AND d.preview_verified_at>now()-interval '90 seconds'
            AND EXISTS(SELECT 1 FROM reply_candidates c JOIN contacts ct
              ON ct.owner_tg_user_id=c.owner_tg_user_id AND ct.peer_tg_user_id=c.peer_tg_user_id
              WHERE c.id=d.candidate_id AND c.state='drafted' AND ct.policy='draft_only' AND ct.history_enabled
                AND c.created_at>now()-interval '24 hours'
                AND NOT EXISTS(SELECT 1 FROM conversation_messages m WHERE m.owner_tg_user_id=c.owner_tg_user_id
                  AND m.peer_tg_user_id=c.peer_tg_user_id AND m.tg_message_id>c.trigger_tg_message_id)) RETURNING d.id""", (row_id, body)).fetchone()
        db.commit()
        if claimed and send_claim(db, sender, 'preview', row_id, text) == 'rate_limited':
            return
    db.commit()


def main():
    import psycopg
    parser = argparse.ArgumentParser()
    parser.add_argument('--preflight', action='store_true')
    args = parser.parse_args()
    if args.preflight:
        print(json.dumps(preflight()))
        return
    sender = BotSender(read_bot_token())
    with psycopg.connect(DSN) as db:
        if not db.execute('SELECT pg_try_advisory_lock(%s)', (LOCK,)).fetchone()[0]:
            return
        db.commit()
        LOG.info('Notification route ready version=%s chat_id=%s compression_exhaustion=General other_topic=%s',
                 ROUTE_VERSION, DESTINATION, TOPIC)
        while True:
            try:
                cycle(db, sender)
            except psycopg.OperationalError:
                raise  # systemd restarts with a fresh connection after DB/network recovery.
            except Exception as exc:
                db.rollback()
                LOG.error('Notification cycle failed type=%s', type(exc).__name__)
            time.sleep(5)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    main()
