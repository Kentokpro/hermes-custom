"""One content-free General notice for a terminal compression recovery family.

The established notifier already routes this alert-key class to General. This
module only appends an outbox row; it never contacts Telegram and never resets
an uncertain/delivered notification. A later successful receipt does not erase
the historical fact that the budget was exhausted at the recorded timestamp.
"""
from __future__ import annotations

from datetime import datetime
import re
import uuid

from .adaptive_policy import recovery_policy_hash, validate_recovery_policy


ALERT_PREFIX = 'nscontact-compression-exhausted-v1:'
NOTIFICATION_OWNER = __HC_ACCOUNT_A__
PROFILES = {
    'primary': ('первичное', 'gpt-6-luna-900k / high'),
    'secondary': ('вторичное', 'gpt-6.1-terra-900k / low'),
}

# These describe deliberate permission/lifecycle waits, not a broken model or
# source contract. Ordinary readiness/catalog waits never enter a blocked state;
# keeping their explicit codes here also prevents a defensive reconciliation
# from escalating a permission change into a technical-error message.
_SILENT_WAIT_CODES = frozenset({
    'external_gate_off', 'contact_handler_disabled', 'compression_paused',
    'replies_paused', 'contact_access_disabled', 'contact_handler_paused',
    'unregistered_contact_handler', 'contact_not_allowed', 'executor_missing',
    'executor_paused', 'worker_draining', 'sources_not_ready',
    'recovery_waiting_sources', 'recovery_candidate_waiting_sources',
    'recovery_waiting_catalog', 'recovery_candidate_waiting_permission',
})


def recovery_exhausted_notice(family):
    if not isinstance(family, dict):
        return None
    if (type(family.get('owner_tg_user_id')) is not int
            or family['owner_tg_user_id'] != NOTIFICATION_OWNER
            or type(family.get('peer_tg_user_id')) is not int or family['peer_tg_user_id'] == 0
            or family.get('kind') not in PROFILES
            or family.get('state') != 'exhausted'
            or type(family.get('used_slots')) is not int or family['used_slots'] != 8
            or family.get('winner_receipt_id') is not None
            or family.get('winner_slot_id') is not None):
        return None
    policy = validate_recovery_policy(family.get('policy'))
    if family.get('policy_sha256') != recovery_policy_hash(policy):
        raise ValueError('recovery_alert_policy_identity_mismatch')
    identity = str(uuid.UUID(str(family['id'])))
    finished = family.get('finished_at')
    if not isinstance(finished, datetime) or finished.tzinfo is None:
        raise ValueError('recovery_alert_finished_time_required')
    raw = family.get('last_error_type')
    code = raw if isinstance(raw, str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}', raw) else 'unresolved_model_outcome'
    mode, profile = PROFILES[family['kind']]
    text = (
        'HermesExt · исчерпан бюджет восстановления сжатия\n'
        f'Режим: {mode}. Модель: {profile}.\n'
        f'Контакт Telegram ID: {family["peer_tg_user_id"]}.\n'
        f'На {finished.isoformat()} зарегистрированы 8 попыток; принятого результата нет.\n'
        'Расписание ожиданий: 2, 5, 8, 11 и 14 минут, затем 1 час и 4 часа; '
        'больший Retry-After увеличивает ожидание.\n'
        f'Последний код исхода: {code}.\n'
        'Автоматические повторы этого пакета завершены. Исходники, память и квитанции сохранены. '
        'Неизвестный исход не доказывает, что провайдер не выполнил запрос.\n'
        f'Очередь восстановления: {identity}\n'
        'Поздний проверенный ответ может изменить текущий статус; требуется проверка:\n'
        f'/opt/hermes_ext/contact-store/nscontact-cli status --owner {NOTIFICATION_OWNER} '
        f'--peer {family["peer_tg_user_id"]}'
    )
    return ALERT_PREFIX + identity, text


def queue_exhausted(db, family):
    """Re-read and lock real state before creating a notification exactly once.

    Call after the result transaction has committed. A notifier/outbox error
    must not roll back a provider receipt. Repeated reconciliation is safe.
    """
    family_id = str(uuid.UUID(str(family['id'])))
    with db.transaction():
        current = db.execute('SELECT * FROM public.nscontact_recovery_families WHERE id=%s FOR UPDATE',
                             (family_id,)).fetchone()
        if not current:
            return None
        notice = recovery_exhausted_notice(dict(current))
        if notice is None:
            return None
        counters = db.execute('''SELECT count(*) AS total,
            count(*) FILTER (WHERE state IN ('pending','leased','dispatched')) AS active
            FROM public.nscontact_recovery_slots WHERE family_id=%s''', (family_id,)).fetchone()
        credited=db.execute('SELECT count(*) AS n FROM public.nscontact_pg_slot_credits WHERE family_id=%s',
                            (family_id,)).fetchone()['n']
        if counters['total']-credited != 8 or counters['active'] != 0:
            raise ValueError('recovery_exhaustion_slots_inconsistent')
        candidate = db.execute('''SELECT id FROM public.nscontact_recovery_candidates
            WHERE family_id=%s AND status='pending' LIMIT 1''', (family_id,)).fetchone()
        if candidate:
            return None
        key, text = notice
        row = db.execute('''INSERT INTO public.system_alerts(alert_key,text)
            VALUES(%s,%s) ON CONFLICT(alert_key) DO NOTHING RETURNING id''', (key, text)).fetchone()
        return {'alert_key': key, 'created': row is not None, 'family_id': family_id}


def reconcile_exhausted_alerts(db, *, owner_id=None, peer_id=None, limit=100):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('invalid_recovery_alert_limit')
    if owner_id is not None and owner_id != NOTIFICATION_OWNER:
        return {'inspected': 0, 'created': 0}
    families = db.execute('''SELECT f.id FROM public.nscontact_recovery_families f
        LEFT JOIN public.system_alerts a ON a.alert_key=%s||f.id::text
        WHERE f.owner_tg_user_id=%s AND f.state='exhausted' AND f.used_slots=8
          AND f.winner_receipt_id IS NULL AND a.id IS NULL
          AND (%s::bigint IS NULL OR f.peer_tg_user_id=%s)
        ORDER BY f.finished_at,f.id LIMIT %s''',
        (ALERT_PREFIX, NOTIFICATION_OWNER, peer_id, peer_id, limit)).fetchall()
    created = 0
    for family in families:
        result = queue_exhausted(db, family)
        created += int(bool(result and result['created']))
    return {'inspected': len(families), 'created': created}


def recovery_blocked_notice(family):
    """Describe a durable technical hold without inventing budget exhaustion.

    Source/profile/integrity drift is an intentional safety stop that requires
    human investigation. An unrecognized permanent provider result also needs
    attention; blindly retrying it is not authorized. Neither is an OFF switch.
    """
    if not isinstance(family, dict):
        return None
    if (type(family.get('owner_tg_user_id')) is not int
            or family['owner_tg_user_id'] != NOTIFICATION_OWNER
            or type(family.get('peer_tg_user_id')) is not int or family['peer_tg_user_id'] == 0
            or family.get('kind') not in PROFILES or family.get('state') != 'blocked'
            or type(family.get('used_slots')) is not int or not 0 <= family['used_slots'] <= 8
            or family.get('winner_receipt_id') is not None
            or family.get('winner_slot_id') is not None):
        return None
    raw = family.get('last_error_type')
    if ((isinstance(raw, str) and raw in _SILENT_WAIT_CODES)
            or (isinstance(raw, str) and raw.startswith('sources_not_ready:'))):
        return None
    policy = validate_recovery_policy(family.get('policy'))
    if family.get('policy_sha256') != recovery_policy_hash(policy):
        raise ValueError('recovery_alert_policy_identity_mismatch')
    identity = str(uuid.UUID(str(family['id'])))
    finished = family.get('finished_at')
    if not isinstance(finished, datetime) or finished.tzinfo is None:
        raise ValueError('recovery_alert_finished_time_required')
    code = raw if isinstance(raw, str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,160}', raw) else 'recovery_requires_review'
    mode, profile = PROFILES[family['kind']]
    publication = (
        'Публикация этого пакета также заблокирована до проверки исходников, профиля или целостности результата.'
        if family.get('publication_blocked') is True else
        'Поздний проверенный ответ может изменить текущий статус; проверьте его перед ручным вмешательством.'
    )
    text = (
        'HermesExt · сжатие остановлено, требуется разбор\n'
        f'Режим: {mode}. Модель: {profile}.\n'
        f'Контакт Telegram ID: {family["peer_tg_user_id"]}.\n'
        f'Остановка зарегистрирована: {finished.isoformat()}.\n'
        f'Использовано попыток: {family["used_slots"]} из 8. Принятого результата нет.\n'
        f'Код причины: {code}.\n'
        'Новые автоматические запросы этого пакета остановлены. '
        'Исходники, память и квитанции сохранены.\n'
        + publication + '\n'
        f'Очередь восстановления: {identity}\n'
        f'/opt/hermes_ext/contact-store/nscontact-cli status --owner {NOTIFICATION_OWNER} '
        f'--peer {family["peer_tg_user_id"]}'
    )
    # Keep the established family-key namespace: the installed notifier routes
    # it to General and its UNIQUE constraint permits only one terminal notice,
    # including a family whose state changes after a late response.
    return ALERT_PREFIX + identity, text


def queue_blocked(db, family):
    """Persist a technical-hold notice after the receipt/state commit."""
    family_id = str(uuid.UUID(str(family['id'])))
    with db.transaction():
        current = db.execute('SELECT * FROM public.nscontact_recovery_families WHERE id=%s FOR UPDATE',
                             (family_id,)).fetchone()
        if not current:
            return None
        notice = recovery_blocked_notice(dict(current))
        if notice is None:
            return None
        # A still-publishable saved result has priority. A source/profile hold
        # with publication_blocked=true needs a notice even if a receipt exists.
        if not current.get('publication_blocked'):
            candidate = db.execute('''SELECT id FROM public.nscontact_recovery_candidates
                WHERE family_id=%s AND status='pending' LIMIT 1''', (family_id,)).fetchone()
            if candidate:
                return None
        key, text = notice
        row = db.execute('''INSERT INTO public.system_alerts(alert_key,text)
            VALUES(%s,%s) ON CONFLICT(alert_key) DO NOTHING RETURNING id''', (key, text)).fetchone()
        return {'alert_key': key, 'created': row is not None, 'family_id': family_id}


def reconcile_terminal_alerts(db, *, owner_id=None, peer_id=None, limit=100):
    """Cover exhausted budgets and irreversible technical holds in one scan."""
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('invalid_recovery_alert_limit')
    if owner_id is not None and owner_id != NOTIFICATION_OWNER:
        return {'inspected': 0, 'created': 0}
    families = db.execute('''SELECT f.id,f.state FROM public.nscontact_recovery_families f
        LEFT JOIN public.system_alerts a ON a.alert_key=%s||f.id::text
        WHERE f.owner_tg_user_id=%s AND (f.state='blocked' OR (f.state='exhausted' AND f.used_slots=8))
          AND f.winner_receipt_id IS NULL AND a.id IS NULL
          AND (%s::bigint IS NULL OR f.peer_tg_user_id=%s)
        ORDER BY f.finished_at,f.id LIMIT %s''',
        (ALERT_PREFIX, NOTIFICATION_OWNER, peer_id, peer_id, limit)).fetchall()
    created = 0
    for family in families:
        result = (queue_blocked if family['state'] == 'blocked' else queue_exhausted)(db, family)
        created += int(bool(result and result['created']))
    from .pg_lock_recovery import LocalRecovery
    local=LocalRecovery(db).reconcile_alerts(owner_id,peer_id,limit)
    return {'inspected':len(families)+local['inspected'],'created':created+local['created']}


def suppress_pending_after_success(db, family):
    """Cancel only an unclaimed family failure notice in the winner transaction.

    Schema005 adds the truthful ``cancelled`` outbox state. The unchanged
    notifier claims only pending rows, so a race is serialized by its existing
    conditional UPDATE. An already claimed/sent/uncertain delivery is retained.
    """
    identity = str(uuid.UUID(str(family['id'])))
    with db.transaction():
        current = db.execute('SELECT * FROM public.nscontact_recovery_families WHERE id=%s FOR UPDATE',
                             (identity,)).fetchone()
        if (not current or current['owner_tg_user_id'] != NOTIFICATION_OWNER
                or current['state'] != 'published' or current['winner_receipt_id'] is None
                or current['winner_slot_id'] is None
                or not (current.get('result_block_id') or current.get('result_view_id'))):
            return {'cancelled': False, 'family_id': identity}
        policy=validate_recovery_policy(current['policy'])
        if current['policy_sha256'] != recovery_policy_hash(policy):
            raise ValueError('recovery_alert_policy_identity_mismatch')
        row=db.execute('''UPDATE public.system_alerts SET state='cancelled',
            notification_error_type='recovery_completed_before_notification'
            WHERE alert_key=%s AND state='pending' RETURNING id''',
            (ALERT_PREFIX+identity,)).fetchone()
        return {'cancelled': row is not None, 'family_id': identity}
