"""Main Hermes plugin adapter. No accounts, tokens or instructions are read from tool arguments."""

from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from threading import Event, RLock

from .approval import Confirmation, snapshot, workspace_confirmation
from .base import Principal, Rejected, Tx, digest, require
from .service import READS, WRITES, Registry
from .transport import frozen, register_tools

_current = ContextVar("hermes_ext_e5_turn", default=None)


def _subject(p):
    # The snapshot and the tool call may have different read timestamps.
    return (p.channel, p.account, p.actor, p.chat, p.event, p.origin, p.fragment, p.binding)


class Publication:
    """Track only the authorization metadata of E5 data disclosed to one model turn."""

    def __init__(self):
        self.lock = RLock()
        self.subject = self.identity = None
        self.sources = {}
        self.invalid = False

    def track(self, registry):
        # Do not mutate the shared registry or leak context between simultaneous turns.
        tracked = Registry(
            registry.connect, registry.gate, registry.can_read, registry.verify, registry.reader
        )
        tracked._on_release = self._observe
        return tracked

    def _observe(self, tx):
        with self.lock:
            if self.identity is None:
                self.subject = _subject(tx.p)
                self.identity = dict(tx.identity)
            if self.subject != _subject(tx.p) or tx.identity != self.identity:
                self.invalid = True
            for oid, version in tx.files.used.items():
                if self.sources.setdefault(oid, version) != version:
                    self.invalid = True
            require(not self.invalid, "publication_withheld")

    def check(self, registry, p, *, before_prompt=False):
        with self.lock:
            if self.identity is None and not before_prompt:
                return
            require(not self.invalid and self.subject in (None, _subject(p)), "publication_withheld")
            try:
                with registry.connect() as db:
                    db.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY")
                    db.execute("SET LOCAL lock_timeout='2s'")
                    db.execute("SET LOCAL statement_timeout='5s'")
                    tx = Tx(db, p, registry.gate, registry.can_read, registry.verify)
                    if self.identity is None:
                        self._observe(tx)
                    require(tx.identity == self.identity, "publication_withheld")
                    tx.files.used.update(self.sources)
                    tx.revalidate("publication_withheld")
                    tx.check()
            except Exception:
                self.invalid = True
                raise Rejected("publication_withheld") from None


@dataclass(frozen=True)
class VerifiedTurn:
    registry: Registry
    principal: Principal
    alive: Event
    authorized: frozenset
    publication: Publication
    confirmation: Confirmation | None = None


def signature(op, args):
    """Call only in authenticated transport code, never expose as a model operation."""
    return digest([op, args])


@contextmanager
def turn(registry, principal, *, current_attempt, approved=(), confirmation=None, publication=None):
    require(
        isinstance(principal, Principal) and principal.via_hermes and not principal.confirmed,
        "invalid_turn",
    )
    require(
        confirmation is None
        or (
            isinstance(confirmation, Confirmation)
            and confirmation.principal == principal
            and not confirmation.closed
        ),
        "invalid_turn",
    )
    live = Event()
    live.set()

    def gate(p):
        if not live.is_set() or current_attempt() is not True or registry.gate(p) is not True:
            live.clear()
            return False
        return True

    require(gate(principal), "permission_unavailable")
    boundary = publication or Publication()
    scoped = boundary.track(
        Registry(registry.connect, gate, registry.can_read, registry.verify, registry.reader)
    )
    grants = frozenset(signature(name, args) for name, args in approved)
    token = _current.set(VerifiedTurn(scoped, principal, live, grants, boundary, confirmation))
    try:
        yield
        if publication is not None and boundary.identity is not None:
            check_publication()
    finally:
        live.clear()
        if confirmation is not None:
            confirmation.close()
        _current.reset(token)


def active():
    value = _current.get()
    require(value is not None and value.alive.is_set(), "no_verified_turn")
    require(value.registry.gate(value.principal), "permission_unavailable")
    return value


def check_publication():
    """Run inside the verified turn immediately before publishing a delayed answer."""
    value = active()
    value.publication.check(value.registry, value.principal)


def principal_for(op, args):
    v = active()
    if op in READS:
        if op == "conversation.get":
            require(
                v.principal.channel == "workspace_web" and v.principal.chat == args.get("id"), "forbidden"
            )
        return v.principal
    require(op in WRITES and op != "conversation.bind", "use_authorized_workspace")
    if signature(op, args) not in v.authorized:
        require(v.confirmation is not None, "confirmation_required")
        # A first write may be the very first E5 request in a plain conversation.
        # Pin its verified writer before handing control to an approval callback.
        v.publication.check(v.registry, v.principal, before_prompt=True)
        require(v.confirmation.approve(v.principal, op, args) is True, "confirmation_denied")
        active()
    return replace(v.principal, confirmed=True)


class Router:
    def execute(self, principal, op, args):
        value = active()
        # The confirmation callback may have yielded control to another thread.
        # Execute a detached copy, never ask again for a changed operation here.
        request = snapshot(args)
        registry = value.registry
        if op in READS:
            require(principal == principal_for(op, request), "permission_unavailable")
        else:
            require(op in WRITES and op != "conversation.bind", "use_authorized_workspace")
            require(principal == replace(value.principal, confirmed=True), "invalid_turn")
            mark = signature(op, request)
            if mark not in value.authorized:
                consent = value.confirmation
                require(
                    consent is not None and consent.valid(value.principal, mark), "invalid_confirmation"
                )

                def gate(p):
                    return value.registry.gate(p) and consent.valid(value.principal, mark)

                registry = value.publication.track(
                    Registry(registry.connect, gate, registry.can_read, registry.verify, registry.reader)
                )
        return registry.execute(principal, op, request)


def register(ctx):
    """Entry point for the main profile. Tool calls without a verified turn fail closed."""
    return register_tools(ctx, Router(), principal_for)


def workspace_principal(job):
    return Principal(
        "workspace_web",
        str(job.actor.account_id),
        job.actor.actor_id,
        job.conversation_id,
        job.request_id,
        datetime.fromtimestamp(job.context["e5_received"], timezone.utc)
        if "e5_received" in job.context
        else datetime.now(timezone.utc),
        via_hermes=True,
        binding=frozen(job.context),
    )


class DeliveryGuard:
    """Check R33 deltas, questions and final references after a tool used E5 data.

    Sink callbacks may run in a different thread, so bind them to the host job
    and its permission generation, not to an ambient tool ContextVar.
    """

    def __init__(self, sink, executor, job, cancelled, publication):
        self.target, self.job, self.cancelled = sink, job, cancelled
        self.publication, self.factory = publication, executor.e5_factory
        self.generation = job.context["admission_generation"]
        self.attempt = job.attempt_token
        self.principal = workspace_principal(job)
        self.context_digest = digest(job.context)
        self.closed = Event()

    def _same_job(self):
        require(
            not self.closed.is_set()
            and not self.cancelled.is_set()
            and self.attempt == self.job.attempt_token
            and self.generation == self.job.context["admission_generation"]
            and self.context_digest == digest(self.job.context)
            and _subject(self.principal) == _subject(workspace_principal(self.job)),
            "publication_withheld",
        )

    def check(self):
        with self.publication.lock:
            require(not self.closed.is_set(), "publication_withheld")
            if self.publication.identity is None:
                return
            try:
                self._same_job()
                registry = self.factory(self.job.actor, self.generation)
                self.publication.check(registry, self.principal)
                self._same_job()
            except Exception:
                self.publication.invalid = True
                raise Rejected("publication_withheld") from None

    def delta(self, text):
        self.check()
        self.target.delta(text)

    def question(self, kind, text, options=()):
        self.check()
        # A person may take minutes to answer. Do not retain a lock or an open
        # transaction while waiting. An old answer cannot restore an invalid turn.
        answer = self.target.question(kind, text, options)
        self.check()
        return answer

    def close(self):
        self.closed.set()


def workspace_turn(executor, job, cancelled, sink=None, *, publication=None):
    factory = getattr(executor, "e5_factory", None)
    if not callable(factory):
        return nullcontext()
    p = workspace_principal(job)
    registry = factory(job.actor, job.context["admission_generation"])
    attempt = getattr(job, "attempt_token", None)
    pinned_context = digest(job.context)

    def current():
        return (
            not cancelled.is_set()
            and getattr(job, "attempt_token", None) == attempt
            and pinned_context == digest(job.context)
            and _subject(p) == _subject(workspace_principal(job))
            and registry.gate(p) is True
        )

    trusted = None
    if sink is not None and "e5_received" in job.context:
        require(
            job.context.get("verified_actor_id") == p.actor
            and str(job.context.get("verified_account_id")) == p.account
            and job.context.get("conversation_id") == p.chat
            and job.context.get("request_id") == p.event,
            "invalid_context",
        )
        trusted = workspace_confirmation(p, job, sink, current)
    return turn(
        registry,
        p,
        current_attempt=current,
        confirmation=trusted,
        publication=publication or (Publication() if sink is not None else None),
    )
