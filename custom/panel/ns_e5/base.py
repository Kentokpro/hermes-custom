"""Source and principal are produced by verified transports, never deserialized from tool input."""

import hashlib
import json
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb

from .scope import Disclosure, SourceScope


class Rejected(ValueError):
    def __init__(self, code, **details):
        super().__init__(code)
        self.code = code
        self.details = plain(details)


def require(condition, code="invalid_input", **details):
    if not condition:
        raise Rejected(code, **details)


def plain(x):
    return json.loads(json.dumps(x, default=str, ensure_ascii=False, allow_nan=False))


def digest(x):
    return hashlib.sha256(
        json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def ident(v):
    try:
        require(isinstance(v, str) and str(uuid.UUID(v)) == v)
    except (ValueError, TypeError):
        raise Rejected("invalid_uuid") from None
    return v


def new():
    return str(uuid.uuid4())


def string(v, limit=4000):
    require(isinstance(v, str) and v.strip() and len(v) <= limit and "\0" not in v)
    return v.strip()


def strings(v, maxlen=200):
    require(isinstance(v, list) and len(v) <= 60)
    return [string(s, maxlen) for s in v]


def fields(d, required="", optional=""):
    r = set(required.split())
    require(isinstance(d, dict) and r <= d.keys() <= r.union(optional.split()), "invalid_fields")


def namekey(v):
    name = " ".join(string(v, 200).split())
    return name, string(unicodedata.normalize("NFKC", name).casefold(), 400)


def when(value):
    if value is None:
        return None
    try:
        t = datetime.fromisoformat(string(value, 42))
        require(t.tzinfo is not None, "timezone_required")
        return t
    except ValueError:
        raise Rejected("invalid_instant") from None


def calendar_date(value):
    try:
        d = date.fromisoformat(string(value, 10))
        require(d.isoformat() == value)
        return d
    except ValueError:
        raise Rejected("invalid_date") from None


def due(value, sent):
    if value is None:
        return None, None, None
    fields(value, "text", "zone instant date")
    raw = string(value["text"], 200)
    zone = string(value.get("zone", "Asia/Bangkok"), 64)
    try:
        tz = ZoneInfo(zone)
    except (KeyError, ValueError):
        raise Rejected("invalid_zone") from None
    moment = when(value.get("instant"))
    require(not (moment and value.get("date")))
    expr = raw.lower()
    day = (
        moment.astimezone(tz).date()
        if moment
        else calendar_date(value["date"])
        if value.get("date")
        else None
    )
    if expr in ("вчера", "сегодня", "завтра", "послезавтра"):
        expected = sent.astimezone(tz).date() + timedelta(
            days=["вчера", "сегодня", "завтра", "послезавтра"].index(expr) - 1
        )
        require(not day or expected == day, "relative_date_mismatch")
        day = expected
    elif expr in ("скоро", "позже", "потом"):
        require(day is None, "unconfirmed_date")
    elif day is None:
        day = calendar_date(raw)
    return (
        day,
        moment,
        {
            "text": raw,
            "zone": zone,
            "precision": "instant" if moment else "date" if day else "unknown",
            "original_at": sent.isoformat(),
        },
    )


def due_state(row, now=None):
    if row["state"] in ("done", "cancelled", "review", "candidate") or not row.get("due"):
        return None
    now = now or datetime.now(timezone.utc)
    instant = row.get("due_at")
    zone = ZoneInfo(row["due_info"]["zone"])
    if (instant and instant >= now) or (not instant and row["due"] >= now.astimezone(zone).date()):
        return None
    check = row.get("checked_at")
    proven = check and (check >= instant if instant else check.astimezone(zone).date() > row["due"])
    return "overdue" if proven else "unconfirmed_after_due"


@dataclass(frozen=True)
class Principal:
    channel: str
    account: str
    actor: str
    chat: str
    event: str
    sent: datetime
    via_hermes: bool = False
    confirmed: bool = False
    origin: tuple | None = None
    fragment: str = "0"
    binding: tuple | None = None

    def source(self):
        require(
            self.sent.tzinfo is not None and type(self.confirmed) is bool and type(self.via_hermes) is bool
        )
        require(self.origin is None or (type(self.origin) is tuple and len(self.origin) == 4))
        origin = self.origin or (self.channel, self.account, self.chat, self.event)
        return dict(
            channel=self.channel,
            account=self.account,
            actor=self.actor,
            chat=string(self.chat, 160),
            event=string(self.event, 160),
            at=self.sent.isoformat(),
            via_hermes=self.via_hermes,
            origin=[string(v, 160) for v in origin],
            fragment=string(self.fragment, 96),
        )


class Tx:
    def __init__(self, db, principal, gate, can_read, verify, reader=None):
        self.db = db
        self.p = principal
        self.gate = gate
        self.files = Disclosure(db, principal, can_read)
        self.verify = verify
        self.reader = reader
        self.check()
        self.source = principal.source()
        self.identity = row = self.current_identity()
        require(row, "forbidden")
        self.actor = str(row["id"])
        self.telegram = row["telegram_id"]
        self.is_owner = row["is_owner"]
        self.provisional = row["provisional"]
        self.affected = set()

    def current_identity(self):
        policy = self.files.policy
        return self.one(
            """SELECT w.id,w.provisional,m.telegram_id,coalesce(m.is_owner,false) AS is_owner,i.auth_epoch
               FROM e5.identity i JOIN e5.writer w ON w.id=i.manager
               LEFT JOIN e5.manager m ON m.id=w.manager
               WHERE i.channel=%s AND i.account=%s AND i.actor=%s AND w.enabled
                 AND NOT i.pending_auth AND (i.generation_hash IS NULL OR i.generation_hash=%s)
                 AND (m.enabled OR (w.provisional AND i.channel='workspace_web'))""",
            self.p.channel,
            self.p.account,
            self.p.actor,
            policy.generation_hash if isinstance(policy, SourceScope) else None,
        )

    def authorize_operation(self, op):
        # A known Worker pair can manage shared tasks. It cannot testify as a
        # particular owner or supply the Telegram ID required by the 017 table.
        if self.provisional:
            require(
                op not in ("project.create", "task.personal", "result.accept", "result.return"),
                "identity_unresolved",
            )

    def revalidate(self, code):
        require(self.current_identity() == self.identity, code)
        self.validate_binding()
        require(self.files.still_allowed(), code)

    def can_read(self, principal, row):
        return principal == self.p and bool(self.files.allowed([row]))

    def check(self):
        require(self.gate(self.p) is True, "permission_unavailable")

    def validate_binding(self):
        if self.p.binding is not None:
            cid, pid, rev = self.p.binding
            row = self.one("SELECT project_id,rev FROM e5.binding WHERE conversation_id=%s", ident(cid))
            require(row and str(row["project_id"]) == pid and row["rev"] == rev, "binding_changed")

    def run(self, query, *parameters):
        return self.db.execute(query, parameters or None)

    def one(self, query, *params):
        return self.run(query, *params).fetchone()

    def many(self, query, *params):
        return self.run(query, *params).fetchall()

    def get(self, kind, key):
        sql = {
            "project": "SELECT * FROM e5.projects WHERE id=%s",
            "task": "SELECT * FROM e5.task WHERE id=%s",
            "part": "SELECT * FROM e5.part WHERE id=%s",
            "person": "SELECT * FROM e5.person WHERE id=%s",
            "series": "SELECT * FROM e5.series WHERE id=%s",
        }
        require(kind in sql)
        row = self.one(sql[kind], ident(key))
        require(row, "not_found")
        return row

    def human(self):
        require(not self.p.via_hermes or self.p.confirmed, "confirmation_required")

    def collect(self, kind, key):
        self.affected.add(key)
        if kind == "task":
            self.affected.update(
                str(x["project_id"])
                for x in self.many(
                    "SELECT project_id FROM e5.task_project WHERE active AND task_id=%s", key
                )
            )
        if kind == "part":
            self.affected.add(str(self.get("part", key)["project_id"]))

    def event(self, key, before, after, basis):
        self.affected.add(key)
        self.run(
            """INSERT INTO e5.event(id,manager,op,subject,affected,before_value,after_value,source,basis)
          VALUES(%s,%s,%s,%s,%s::uuid[],%s,%s,%s,%s)""",
            self.oid,
            self.actor,
            self.op,
            key,
            sorted(self.affected),
            Jsonb(plain(before)),
            Jsonb(plain(after)),
            Jsonb(self.source),
            string(basis, 800),
        )

    def bump(self, kind, key):
        if kind == "project":
            self.run(
                """INSERT INTO e5.profile(project_id,rev) VALUES(%s,1) ON CONFLICT(project_id)
                         DO UPDATE SET rev=e5.profile.rev+1,changed_at=now()""",
                key,
            )
        elif kind == "task":
            self.run("UPDATE e5.task SET rev=rev+1,changed_at=now() WHERE id=%s", key)
        self.collect(kind, key)
