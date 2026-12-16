"""Stdlib-only isolated entry; the verified root-owned release is the only added path."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from workspace_gateway.entry import main

if __name__ == '__main__':
    try:
        main()
    except Exception:
        print(json.dumps({'status': 'refused_or_failed', 'reason': 'workspace_service_start_failed'}))
        raise SystemExit(1) from None
