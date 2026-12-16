"""Owner-side refresh and sign-in cutover. Never exported as a model or web operation.

All provider decisions enter via trusted in-process callbacks. An error or absent
authority can narrow permissions but cannot give an application principal access.
"""

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

from psycopg.types.json import Jsonb

from .base import digest, ident, plain, require, string
from .scope import READABLE, generation_hash

WEB = "workspace_web"
MAX_LEASE = timedelta(minutes=5)


@dataclass(frozen=True)
class Request:
    source_kind: str
    account_ref: str | None
    nonce: str
    revoked_at: datetime


@dataclass(frozen=True)
class Recipient:
    channel: str
    account: str
    actor: str
    writer: str
    epoch: str
    audience: str | None = None


@dataclass(frozen=True)
class Occurrence:
    id: str
    source_ref: str
    sha256: str | None
    status: str
    route: tuple


@dataclass(frozen=True)
class Permit:
    recipient: Recipient
    occurrence: Occurrence


@dataclass(frozen=True)
class Snapshot:
    request: Request
    expires_at: datetime
    grants: tuple[Permit, ...]


def _operator(db):
    # A caller cannot turn the normal application connection into a syncing role.
    row = db.execute(
        """SELECT current_user <> 'hermes' AND has_table_privilege('e5.authority_stamp','UPDATE')
        AND has_table_privilege('e5.source_scope','DELETE') AS allowed"""
    ).fetchone()
    require(row["allowed"] is True, "operator_required")
    db.execute("SET LOCAL lock_timeout='2s'")
    db.execute("SET LOCAL statement_timeout='10s'")


def revoke_source(connect, kind, account_ref):
    """Expire a partition before asking its source for a new snapshot.

    Always commit the denial first. Another invalidation issued while an adapter
    waits takes precedence over that adapter's later response.
    """
    require(kind in READABLE, "source_unknown")
    if account_ref is not None:
        string(account_ref, 256)
    with connect() as db:
        _operator(db)
        row = db.execute(
            """INSERT INTO e5.authority_stamp(source_kind,account_ref,nonce,revoked_at)
              VALUES(%s,%s,gen_random_uuid(),clock_timestamp())
              ON CONFLICT(source_kind,account_ref) DO UPDATE SET nonce=excluded.nonce,
              revoked_at=clock_timestamp(), refreshed_at=NULL, expires_at=NULL,
              grant_count=0,proof_digest=NULL RETURNING nonce,revoked_at""",
            (kind, account_ref),
        ).fetchone()
        db.execute(
            """DELETE FROM e5.source_scope
               WHERE source_kind=%s AND account_ref IS NOT DISTINCT FROM %s""",
            (kind, account_ref),
        )
        return Request(kind, account_ref, str(row["nonce"]), row["revoked_at"])


def refresh_source(connect, kind, account_ref, read_acl):
    """Replace exactly one complete source/account partition, never extend a cached lease."""
    request = revoke_source(connect, kind, account_ref)
    snapshot = read_acl(request)
    require(
        type(snapshot) is Snapshot
        and snapshot.request == request
        and type(snapshot.grants) is tuple
        and isinstance(snapshot.expires_at, datetime)
        and snapshot.expires_at.tzinfo is not None
        and request.revoked_at < snapshot.expires_at <= request.revoked_at + MAX_LEASE,
        "invalid_source_snapshot",
    )
    params = []
    for grant in snapshot.grants:
        require(
            type(grant) is Permit
            and type(grant.recipient) is Recipient
            and type(grant.occurrence) is Occurrence,
            "invalid_source_snapshot",
        )
        user, row = grant.recipient, grant.occurrence
        if user.channel in ("group", "telegram"):
            require(
                string(user.audience, 160) and (user.channel != "telegram" or user.actor == user.audience),
                "invalid_audience",
            )
        require(row.status in READABLE[kind] and len(row.route) == 5, "invalid_source_snapshot")
        params.append(
            (
                user.channel,
                user.account,
                user.actor,
                ident(row.id),
                kind,
                string(row.source_ref, 1024),
                account_ref,
                snapshot.expires_at,
                ident(user.epoch),
                row.sha256,
                row.status,
                Jsonb(row.route),
                user.audience,
                ident(user.writer),
                ident(user.epoch),
            )
        )
    proof = digest(plain(asdict(snapshot)))
    with connect() as db:
        _operator(db)
        result = db.execute(
            """UPDATE e5.authority_stamp SET refreshed_at=clock_timestamp(), expires_at=%s,
                 grant_count=%s,proof_digest=%s WHERE source_kind=%s
                 AND account_ref IS NOT DISTINCT FROM %s AND nonce=%s
                 AND refreshed_at IS NULL AND clock_timestamp()<%s""",
            (
                snapshot.expires_at,
                len(params),
                proof,
                kind,
                account_ref,
                request.nonce,
                snapshot.expires_at,
            ),
        )
        require(result.rowcount == 1, "stale_source_snapshot")
        if params:
            cur = db.cursor()
            cur.executemany(
                """INSERT INTO e5.source_scope(channel,account,actor,occurrence_id,source_kind,
                   source_ref,account_ref,valid_until,writer_epoch,pinned_sha,pinned_status,pinned_route,audience)
                   SELECT %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s WHERE EXISTS(
                      SELECT 1 FROM e5.identity WHERE manager=%s AND auth_epoch=%s)""",
                params,
            )
            require(cur.rowcount == len(params), "stale_source_snapshot")
        require(
            db.execute("SELECT clock_timestamp()<%s AS fresh", (snapshot.expires_at,)).fetchone()["fresh"],
            "stale_source_snapshot",
        )
    return {"count": len(params), "digest": proof, "expires_at": snapshot.expires_at.isoformat()}


def catalog_decisions(connect, request, recipients, occurrence_ids, authorize, *, lease):
    """Convert trusted source decisions to an exact set of grants.

    Supply only source-approved account boundaries and candidate IDs. The source
    callback must freshly resolve its own records, channel, and conversation.
    Registration or matching content in another account never suffices.
    """
    users = tuple(recipients)
    ids = [ident(str(v)) for v in occurrence_ids]
    require(
        len(ids) == len(set(ids)) and type(lease) is timedelta and timedelta(0) < lease <= MAX_LEASE,
        "invalid_source_snapshot",
    )
    with connect() as db:
        db.execute("SET TRANSACTION READ ONLY")
        db.execute("SET LOCAL statement_timeout='5s'")
        rows = db.execute(
            """SELECT occurrence_id,source_ref,sha256,source_status,actor_kind,actor_id,
               conversation_ref,message_ref,thread_ref FROM public.hermes_ext_file_catalog
               WHERE source_kind=%s AND account_ref IS NOT DISTINCT FROM %s AND occurrence_id=ANY(%s::uuid[])
               ORDER BY occurrence_id""",
            (request.source_kind, request.account_ref, ids),
        ).fetchall()
        require(
            {str(x["occurrence_id"]) for x in rows} == set(ids) and len(rows) == len(ids),
            "source_scope_mismatch",
        )
        people = []
        for channel, account, actor, *targets in users:
            require(len(targets) <= 1, "invalid_audience")
            audience = targets[0] if targets else actor if channel == "telegram" else None
            identity = db.execute(
                """SELECT manager,auth_epoch FROM e5.identity WHERE channel=%s AND account=%s AND actor=%s
                    AND NOT pending_auth""",
                (channel, account, actor),
            ).fetchone()
            require(identity, "forbidden")
            people.append(
                Recipient(
                    channel, account, actor, str(identity["manager"]), str(identity["auth_epoch"]), audience
                )
            )
    grants = []
    for current in rows:
        if current["source_status"] not in READABLE[request.source_kind]:
            continue
        row = Occurrence(
            str(current["occurrence_id"]),
            current["source_ref"],
            current["sha256"],
            current["source_status"],
            tuple(
                current[k]
                for k in ("actor_kind", "actor_id", "conversation_ref", "message_ref", "thread_ref")
            ),
        )
        for user in people:
            decision = authorize(request, user, row)
            require(type(decision) is bool, "source_decision_unavailable")
            if decision:
                grants.append(Permit(user, row))
    return Snapshot(request, request.revoked_at + lease, tuple(grants))


@dataclass(frozen=True)
class Challenge:
    account: str
    actor: str
    previous_writer: str
    writer: str
    epoch: str
    previous_generation: str
    receipt_count: int
    receipt_digest: str


@dataclass(frozen=True)
class SignIn:
    """Trusted SSO/Worker result and receipt reconciliation, never from browser form fields."""

    account: str
    actor: str
    writer: str
    epoch: str
    generation: str | int
    sessions_revoked: bool
    sign_in_verified: bool
    receipt_count: int
    receipt_digest: str
    unresolved: int


def _fence(db):
    _operator(db)
    db.execute("SELECT pg_advisory_xact_lock(17450405,1)")
    require(
        db.execute("""SELECT 1 FROM e5.releases WHERE component='registry' AND NOT writable
                          FOR UPDATE""").fetchone(),
        "close_writes_first",
    )


def _receipts(db, old, new):
    # Capture stable identities and content hashes, never expose receipts or attachments.
    rows = db.execute(
        """SELECT id,manager,op,key,digest,source_key,answer FROM e5.receipt
           WHERE manager IN (%s,%s) ORDER BY id""",
        (old, new),
    )
    hashes = [digest(plain(row)) for row in rows]
    return len(hashes), digest(hashes)


def stage_rebind(connect, *, account, actor, previous_writer, writer, current_generation):
    """Close the old pair, revoke its grants and capture a receipt checkpoint."""
    previous = generation_hash(current_generation)
    require(previous is not None and ident(previous_writer) != ident(writer), "invalid_rebind")
    with connect() as db:
        _fence(db)
        row = db.execute(
            """UPDATE e5.identity i SET manager=w.id,provisional=w.provisional FROM e5.writer w
            LEFT JOIN e5.manager m ON m.id=w.manager
            WHERE i.channel='workspace_web' AND i.account=%s AND i.actor=%s AND i.manager=%s
            AND w.id=%s AND w.enabled AND (m.enabled OR w.provisional) AND NOT i.pending_auth
            AND (i.generation_hash IS NULL OR i.generation_hash=%s)
            RETURNING i.auth_epoch,i.pending_auth""",
            (account, actor, previous_writer, writer, previous),
        ).fetchone()
        require(row and row["pending_auth"], "invalid_rebind")
        epoch = str(row["auth_epoch"])
        n, h = _receipts(db, previous_writer, writer)
        result = db.execute(
            """UPDATE e5.web_transition SET previous_generation=%s,receipt_count=%s,receipt_digest=%s
           WHERE epoch=%s AND previous_writer=%s AND new_writer=%s""",
            (previous, n, h, epoch, previous_writer, writer),
        )
        require(result.rowcount == 1, "invalid_rebind")
        return Challenge(account, actor, previous_writer, writer, epoch, previous, n, h)


def activate_web(connect, challenge, sign_in):
    """Only reopen after independent sign-in, session revocation and receipt comparison."""
    require(type(challenge) is Challenge, "invalid_rebind")
    proof = sign_in(challenge)
    require(
        type(proof) is SignIn
        and proof.sessions_revoked is True
        and proof.sign_in_verified is True
        and type(proof.unresolved) is int
        and proof.unresolved == 0
        and (
            proof.account,
            proof.actor,
            proof.writer,
            proof.epoch,
            proof.receipt_count,
            proof.receipt_digest,
        )
        == (
            challenge.account,
            challenge.actor,
            challenge.writer,
            challenge.epoch,
            challenge.receipt_count,
            challenge.receipt_digest,
        ),
        "reauthorization_required",
    )
    current = generation_hash(proof.generation)
    require(current is not None and current != challenge.previous_generation, "reauthorization_required")
    with connect() as db:
        _fence(db)
        require(
            _receipts(db, challenge.previous_writer, challenge.writer)
            == (challenge.receipt_count, challenge.receipt_digest),
            "receipt_drift",
        )
        require(
            not db.execute(
                """SELECT 1 FROM e5.web_transition WHERE account=%s AND actor=%s
                AND previous_generation=%s""",
                (challenge.account, challenge.actor, current),
            ).fetchone(),
            "retired_generation",
        )
        updated = db.execute(
            """UPDATE e5.web_transition SET reauthenticated=clock_timestamp(), proof_digest=%s
               WHERE epoch=%s AND previous_writer=%s AND new_writer=%s AND previous_generation=%s
               AND account=%s AND actor=%s AND receipt_digest=%s AND receipt_count=%s
               AND reauthenticated IS NULL""",
            (
                digest(plain(asdict(proof))),
                challenge.epoch,
                challenge.previous_writer,
                challenge.writer,
                challenge.previous_generation,
                challenge.account,
                challenge.actor,
                challenge.receipt_digest,
                challenge.receipt_count,
            ),
        )
        require(updated.rowcount == 1, "invalid_rebind")
        active = db.execute(
            """UPDATE e5.identity i SET pending_auth=false,generation_hash=%s
               FROM e5.writer w LEFT JOIN e5.manager m ON m.id=w.manager
               WHERE i.channel='workspace_web' AND i.account=%s AND i.actor=%s AND i.manager=%s
               AND i.manager=w.id AND w.enabled AND (m.enabled OR w.provisional)
               AND i.auth_epoch=%s AND i.pending_auth""",
            (current, challenge.account, challenge.actor, challenge.writer, challenge.epoch),
        )
        require(active.rowcount == 1, "invalid_rebind")
    return {"writer": proof.writer, "reconciled": proof.receipt_count}


def renew_web(connect, *, account, actor):
    """Reissue a disabled challenge after drift, or move a verified pair to a new controller epoch.

    The prior generation is recovered from the trusted owner ledger, never from
    unverified user input. This cannot enroll a new pair or change its identity.
    """
    with connect() as db:
        _fence(db)
        current = db.execute(
            """SELECT i.manager, i.pending_auth, i.generation_hash,
               p.previous_writer,p.previous_generation
               FROM e5.identity i LEFT JOIN e5.web_transition p ON i.auth_epoch=p.epoch
               WHERE i.channel='workspace_web' AND i.account=%s AND i.actor=%s FOR UPDATE OF i""",
            (account, actor),
        ).fetchone()
        require(current, "invalid_rebind")
        previous = current["previous_generation"] if current["pending_auth"] else current["generation_hash"]
        require(previous is not None, "invalid_rebind")
        writer = str(current["manager"])
        old = str(current["previous_writer"]) if current["pending_auth"] else writer
        db.execute(
            """DELETE FROM e5.source_scope WHERE (channel,account,actor)=('workspace_web',%s,%s)""",
            (account, actor),
        )
        epoch = str(
            db.execute(
                """UPDATE e5.identity SET auth_epoch=gen_random_uuid(),pending_auth=true,generation_hash=NULL
               WHERE (channel,account,actor)=('workspace_web',%s,%s) RETURNING auth_epoch""",
                (account, actor),
            ).fetchone()["auth_epoch"]
        )
        count, checkpoint = _receipts(db, old, writer)
        db.execute(
            """INSERT INTO e5.web_transition(epoch,account,actor,previous_writer,new_writer,
              previous_generation,receipt_count,receipt_digest) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)""",
            (epoch, account, actor, old, writer, previous, count, checkpoint),
        )
        return Challenge(account, actor, old, writer, epoch, previous, count, checkpoint)


@dataclass(frozen=True)
class R33Authority:
    """Entry point for source-specific policies in the trusted R33 service.

    Each callback must check this channel and audience under the source's own
    current policy. Neither the catalog, an identical hash, nor a successful
    verify call grants permissions. There is deliberately no default policy.
    """

    catalog: object
    telegram_bot: object = None
    telegram_mtproto: object = None
    chatgpt_rdc: object = None
    workspace: object = None

    def __call__(self, request, recipient, occurrence):
        adapters = {
            "telegram_bot": {"bot_cas"},
            "telegram_mtproto": {"mtproto_broker"},
            "chatgpt_rdc": {"chatgpt_bridge"},
            "workspace": {"workspace_cas", "workspace_media_temp", "mtproto_broker"},
        }
        kind = request.source_kind
        require(kind in adapters, "source_unknown")
        authority = getattr(self, kind)
        require(callable(authority), "source_decision_unavailable")
        decision = authority(request, recipient, occurrence)
        require(type(decision) is bool, "source_decision_unavailable")
        if not decision:
            return False
        with self.catalog.connect() as db:
            db.execute("SET TRANSACTION READ ONLY")
            db.execute("SET LOCAL statement_timeout='5s'")
            row = self.catalog.get_row(db, self.catalog.occurrence_id(occurrence.id))
        require(
            (
                str(row["occurrence_id"]),
                row["source_kind"],
                row["account_ref"],
                row["source_ref"],
                row["sha256"],
                row["source_status"],
            )
            == (
                occurrence.id,
                kind,
                request.account_ref,
                occurrence.source_ref,
                occurrence.sha256,
                occurrence.status,
            ),
            "source_scope_mismatch",
        )
        locator = row.get("original_locator") or {}
        if not occurrence.sha256 or locator.get("adapter") not in adapters[kind]:
            return False
        # The existing R33 method verifies CAS, temporary upload, Broker or
        # bridge independently, never a fallback to identical content elsewhere.
        result = self.catalog.verify(row)
        return (
            result.get("original_verified") is True
            and result.get("occurrence_id") == occurrence.id
            and result.get("adapter") == locator["adapter"]
            and result.get("sha256") == occurrence.sha256
            and result.get("size_bytes") == row["size_bytes"]
            and row["size_bytes"] is not None
        )
