"""One execution lane, durable intake, request-bound questions and cancellation."""

from __future__ import annotations

import fcntl
import os
import stat
import time
from pathlib import Path
from threading import Event, Lock, Thread

from .contracts import FinalOutcome, Job
from .errors import GatewayError, StaleAttempt
from .schema import SAFE_CODES


class ProcessLock:
    def __init__(self, path: Path):
        self.fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        info = os.fstat(self.fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            os.close(self.fd)
            raise GatewayError("unsafe_worker_lock", 503)
        try:
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(self.fd)
            raise GatewayError("gateway_already_running", 503) from exc

    def close(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


class RequestSink:
    def __init__(self, engine, job: Job, cancelled: Event):
        self.engine, self.job, self.cancelled = engine, job, cancelled

    def _check(self):
        if self.cancelled.is_set() or self.engine.store.cancelled(self.job):
            self.cancelled.set()
            raise GatewayError("execution_interrupted", 409)
        if not self.engine.store.observe_publication(self.job, self.engine.admission):
            self.cancelled.set()
            raise GatewayError("admission_revoked", 423)

    def delta(self, value: str):
        self._check()
        self.engine.store.delta(self.job, value, publication=self.engine.admission)

    def question(self, kind: str, value: str, options: tuple[str, ...] = ()):
        self._check()
        kind = "decision" if kind == "permission" else kind
        qid = self.engine.store.question(self.job, kind, value, options, publication=self.engine.admission)
        while not self.cancelled.wait(0.1):
            try:
                self._check()
                answer = self.engine.store.answer(self.job, qid)
            except (GatewayError, StaleAttempt):
                self.cancelled.set()
                return {"choice": "deny", "cancelled": True}
            if answer is not None:
                return answer
        return {"choice": "deny", "cancelled": True}


class Engine:
    def __init__(self, store, executor, admission):
        self.store, self.executor, self.admission = store, executor, admission
        self.process_lock = ProcessLock(store.directory / "gateway.lock")
        try:
            self.epoch = store.new_epoch()
        except BaseException:
            self.process_lock.close()
            raise
        self.stop_event, self.wake_event = Event(), Event()
        self.current_lock = Lock()
        self.current = None
        self.thread = None
        self.last_reconcile = 0.0
        self.last_file_link_check = 0.0

    def start(self):
        self.thread = Thread(target=self._loop, name="workspace-dispatch", daemon=True)
        self.thread.start()

    def notify(self):
        self.wake_event.set()

    def request_cancel(self, request_id: str):
        with self.current_lock:
            if self.current and self.current[0].request_id == request_id:
                self.current[1].set()
        self.notify()

    def _watch(self, job: Job, cancelled: Event, finished: Event):
        while not finished.wait(0.15):
            try:
                if self.stop_event.is_set() or self.store.cancelled(job):
                    cancelled.set()
                    return
                if not self.store.observe_publication(job, self.admission):
                    cancelled.set()
                    return
            except Exception:
                cancelled.set()
                return

    def _execute(self, job: Job):
        cancelled, finished = Event(), Event()
        watcher = Thread(target=self._watch, args=(job, cancelled, finished), daemon=True)
        with self.current_lock:
            self.current = job, cancelled
        watcher.start()
        try:
            try:
                if not self.store.observe_publication(job, self.admission):
                    result = FinalOutcome("error", job.native_session_id,
                                          safe_error_code="execution_not_authorized",
                                          external_effects_possible=False)
                else:
                    result = self.executor.run(job, RequestSink(self, job, cancelled), cancelled)
                if result.safe_error_code is not None and result.safe_error_code not in SAFE_CODES:
                    result = FinalOutcome("checking", job.native_session_id, safe_error_code="execution_uncertain")
            except Exception:
                # Dispatch without reliable proof remains unknown. A failure
                # saving a *known* receipt is deliberately handled separately.
                result = FinalOutcome("checking", job.native_session_id, safe_error_code="execution_uncertain")
            try:
                self.store.finish(job, result, publication=self.admission)
            except Exception:
                # Do not overwrite a known result with invented uncertainty or
                # dispatch more work while the transport state is unhealthy.
                # On a new epoch recover the exact independent Worker receipt.
                self.stop_event.set()
                raise
        finally:
            finished.set()
            watcher.join(timeout=1)
            with self.current_lock:
                self.current = None

    def _loop(self):
        while not self.stop_event.is_set():
            try:
                if time.monotonic() - self.last_reconcile >= 1:
                    self.last_reconcile = time.monotonic()
                    for uncertain in self.store.unresolved():
                        # A closed observation is sticky even if Worker has no
                        # terminal proof yet or the private lookup fails.
                        self.store.observe_publication(uncertain, self.admission)
                        proof = self.executor.reconcile(uncertain)
                        if proof is not None:
                            self.store.reconcile(self.epoch, uncertain, proof, publication=self.admission)
                # Until a formerly running independent worker is accounted for,
                # keep the single execution lane closed, including other conversations.
                if not self.store.unresolved(limit=1) and self.admission(None)["allowed"]:
                    job = self.store.claim(self.epoch)
                    if job is not None:
                        self._execute(job)
                        continue
                    if time.monotonic() - self.last_file_link_check >= 5:
                        self.last_file_link_check = time.monotonic()
                        self.store.publish_file_links(self.executor, limit=1)
            except Exception:
                # Remain closed; no automatic replay of any claimed attempt.
                pass
            self.wake_event.wait(0.25)
            self.wake_event.clear()

    def close(self):
        self.stop_event.set()
        self.wake_event.set()
        with self.current_lock:
            if self.current:
                self.current[1].set()
        if self.thread is not None:
            self.thread.join(timeout=5)
            if self.thread.is_alive():
                # Keep the process lock: a second dispatcher must not start.
                raise GatewayError("worker_stop_unconfirmed", 503)
        self.process_lock.close()

