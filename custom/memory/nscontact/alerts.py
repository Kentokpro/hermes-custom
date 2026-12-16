"""Durable, content-free compression failure notices for the authorised owner.

Only enqueue into the existing PostgreSQL outbox. The notifier owns delivery,
including committing an uncertain claim before HTTP. No model or Telegram call
is made here, and a duplicate enqueue never resets delivery state.
"""
from __future__ import annotations

import re
import uuid


ALERT_PREFIX = 'nscontact-compression-exhausted-v1:'
NOTIFICATION_OWNER = __HC_ACCOUNT_A__
RETRY_POLICY = {
    'version': 1,
    'max_attempts': 4,
    'additional_attempts': 3,
    'backoff_seconds': [60, 120, 240],
    'unknown_outcomes': 'hold_for_reconciliation',
}
PROFILES = {
    'primary': ('первичное', 'gpt-6-luna-900k / high'),
    'secondary': ('вторичное', 'gpt-6.1-terra-900k / low'),
}


def _eligible(job):
    if not isinstance(job, dict):
        return False
    if (type(job.get('owner_tg_user_id')) is not int
            or job['owner_tg_user_id'] != NOTIFICATION_OWNER
            or job.get('kind') not in PROFILES
            or job.get('state') != 'failed'
            or job.get('error_type') != 'compression_attempts_exhausted'
            or type(job.get('attempt_count')) is not int
            or job['attempt_count'] != 4):
        return False
    metadata = job.get('request_metadata')
    policy = metadata.get('compression_retry_policy') if isinstance(metadata, dict) else None
    if policy != RETRY_POLICY:
        return False
    # Python bool equals int; authorization metadata must have exact types.
    if (any(type(policy.get(name)) is not int
            for name in ('version', 'max_attempts', 'additional_attempts'))
            or any(type(n) is not int for n in policy.get('backoff_seconds', []))):
        return False
    result = job.get('result_metadata') or {}
    if isinstance(result, dict) and (result.get('outcome_known') is False
            or result.get('status') == 'unknown'):
        return False
    return type(job.get('peer_tg_user_id')) is int and job['peer_tg_user_id'] != 0


def compression_exhausted_notice(job):
    """Return the exact outbox key/text, or None outside the approved contract.

    There is one established management forum for this owner. Jobs belonging to
    another owner must never be sent there; they need their own approved route.
    No display name, source content, model output or arbitrary exception is used.
    """
    if not _eligible(job):
        return None
    identity = str(uuid.UUID(str(job['id'])))
    mode, profile = PROFILES[job['kind']]
    metadata = job.get('result_metadata') or {}
    raw_code = metadata.get('error_code') if isinstance(metadata, dict) else None
    code = raw_code if isinstance(raw_code, str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}', raw_code) else 'known_failure'
    text = (
        'HermesExt · сжатие остановлено после 4 попыток\n'
        f'Режим: {mode}. Модель: {profile}.\n'
        f'Контакт Telegram ID: {job["peer_tg_user_id"]}.\n'
        'Выполнены исходная попытка и 3 дополнительных повтора; результата для публикации нет.\n'
        f'Последняя подтверждённая ошибка: {code}.\n'
        'Исходные сообщения, ранее сохранённая память и история попыток сохранены. '
        'Нужна проверка причины; автоматические повторы этого задания завершены.\n'
        f'Задание: {identity}\n'
        '/opt/hermes_ext/contact-store/nscontact-cli status --owner __HC_ACCOUNT_A__'
    )
    return ALERT_PREFIX + identity, text


def queue_compression_exhausted(db, job):
    """Enqueue once inside the caller's transaction; propagate database errors.

    ``ON CONFLICT DO NOTHING`` leaves delivered/uncertain rows untouched. A later
    recovery scan can repeat this operation safely after a process restart.
    """
    notice = compression_exhausted_notice(job)
    if notice is None:
        return None
    key, text = notice
    inserted = db.execute('''INSERT INTO public.system_alerts(alert_key,text)
        VALUES(%s,%s) ON CONFLICT(alert_key) DO NOTHING RETURNING id''',
        (key, text)).fetchone()
    return {'alert_key': key, 'created': inserted is not None}
