"""Explicit binding to the root-installed HermesExt durable ingress edge."""
import sys

_PACKAGE = '/opt/hermes_ext/inbox'
if _PACKAGE not in sys.path:
    sys.path.insert(0, _PACKAGE)

from hermes_ext_inbox_gateway import (allow_final, attach_native_resume, bind_turn_context, enabled,
    command, completion, hold_delivery, install_runner, intercept, record_delivery, record_result)
