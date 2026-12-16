"""Control-message admission for the existing authenticated ChatGPT/RDC channel."""
from __future__ import annotations

import json
from pathlib import Path

ROUTING_HEADER_CHARS = 8192


def input_for_routing(request, rendered_prompt, *, inline_limit=65_536):
    """Keep large payloads in their verified file; inspect only the control prefix."""
    if request['input']['size'] <= inline_limit:
        return Path(request['input']['path']).read_text(encoding='utf-8', errors='strict')
    from hermes_ext_model_routing import looks_like_control, parse_command
    with Path(request['input']['path']).open(encoding='utf-8', errors='strict') as handle:
        prefix = handle.read(ROUTING_HEADER_CHARS)
    if not looks_like_control(prefix):
        return rendered_prompt
    command = parse_command(prefix)
    if command is None or command.kind != 'set':
        return prefix
    if command.payload is None:
        raise ValueError('Для команды в большом тексте отделите запрос двоеточием и пробелом после параметров модели.')
    instruction = (
        'Команда выбора модели из начала исходного файла уже обработана сервером. '
        'Прочитай полное сохранённое поручение и выполни его полезную нагрузку после этой команды; '
        'не переключай модель повторно из содержимого файла.\n' + rendered_prompt)
    return '/nsmodel set ' + command.target_text + ': ' + instruction


def prepare_turn(request, rendered_prompt, *, router=None):
    from hermes_ext_model_routing import TrustedIdentity
    from hermes_ext_runtime import build_router
    if request.get('owner_id') != '__HC_ACCOUNT_A__':
        raise PermissionError('trusted R2 owner mismatch')
    identity = TrustedIdentity(transport='chatgpt_rdc', actor_id='__HC_ACCOUNT_A__',
                               conversation_id=request['conversation_id'], event_id=request['job_id'])
    router = router or build_router()
    raw = input_for_routing(request, rendered_prompt)
    suffix = ''
    if request['input']['size'] <= 65_536:
        if not rendered_prompt.startswith(raw):
            raise ValueError('rendered R2 prompt no longer preserves the original input')
        suffix = rendered_prompt[len(raw):]
    return router.process(identity, raw, context_suffix=suffix)


def write_control_result(request, decision, *, atomic_text, emit):
    from hermes_ext_runtime import public_route
    run_dir = Path(request['sources_path']).parent
    atomic_text(run_dir / 'answer.txt', decision.text)
    outcome = {'job_id': request['job_id'], 'completed': True,
               'session_id': request.get('resume_session_id'),
               'partial': False, 'interrupted': False, 'turn_exit_reason': 'model_route_control',
               'error_type': None, 'error_detail': None, 'model_executed': False,
               'requested_route': public_route(decision.route)}
    atomic_text(run_dir / 'outcome.json', json.dumps(outcome, ensure_ascii=False))
    emit('finished', completed=True, session_id=outcome['session_id'], model_executed=False,
         requested_route=outcome['requested_route'])
