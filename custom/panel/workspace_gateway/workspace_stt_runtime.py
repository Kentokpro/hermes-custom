"""Run the Workspace speech ledger for the lifetime of the production attachment Worker."""

from contextlib import contextmanager
import logging
from pathlib import Path
import subprocess
from threading import Event, Thread

DATABASE_PYTHON = "/opt/hermes_ext/contact-store/.venv/bin/python"
SPEECH_WORKER = Path(__file__).with_name("workspace_stt_jobs.py")
ENV = {"HOME": "/opt/hermes-home", "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}


def supervise(stopping, popen=subprocess.Popen):
    while not stopping.is_set():
        try:
            with popen(
                [DATABASE_PYTHON, "-I", "-B", str(SPEECH_WORKER), "--serve"],
                env=ENV,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                close_fds=True,
            ) as proc:
                while proc.poll() is None and not stopping.wait(1):
                    pass
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait()
        except OSError as exc:
            logging.getLogger(__name__).warning(
                "Workspace attachment STT unavailable (%s)", type(exc).__name__
            )
        if not stopping.is_set():
            logging.getLogger(__name__).warning("Restarting Workspace attachment STT")
            stopping.wait(5)


@contextmanager
def attachment_speech_worker():
    stopping = Event()
    thread = Thread(target=supervise, args=(stopping,), name="workspace-attachment-stt")
    thread.start()
    try:
        yield
    finally:
        stopping.set()
        thread.join()
