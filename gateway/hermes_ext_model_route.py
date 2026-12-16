"""Explicit binding to the root-installed HermesExt routing edge."""
import sys

_PACKAGE = '/opt/hermes_ext/model-routing'
if _PACKAGE not in sys.path:
    sys.path.insert(0, _PACKAGE)

from hermes_ext_gateway import (busy_control_reply, construct_agent, fallback_for_turn,
                               handles_slash, is_control_event, model_prompt, process_admitted,
                               reasoning_for_route, resolve_turn_runtime, verify_agent)
