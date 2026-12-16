"""Successful server-side audio milestones, for correlation with the worker's private ledger."""
import hashlib
import os
import time


def record(phase, record_id, started):
    # These are random recording/speech IDs validated before the worker starts.
    # Keep source text, audio, provider output and user identity out of the journal.
    token = hashlib.sha256(record_id.encode('ascii')).hexdigest()[:24]
    milliseconds = round((time.monotonic() - started) * 1000)
    try:
        os.write(2, f"workspace_voice_timing_v1 {phase} {token} {milliseconds}\n".encode('ascii'))
    except OSError:
        pass  # A logging failure cannot change the outcome of a paid request.
