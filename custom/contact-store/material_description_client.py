"""Managing-profile exact-fragment reader; no direct file paths or DB writes."""
from material_description_worker import rpc
from material_description_contract import ContractError
from contact_materials import ACTORS,CONTROL


def managing_request(request):
    actor=request.get('actor_tg_user_id')
    if actor not in ACTORS or request.get('chat_id') not in (actor,CONTROL):
        raise ContractError('access_denied')
    if request.get('action')!='read_fragment':
        raise ContractError('invalid_action')
    allowed={'action','actor_tg_user_id','chat_id','owner','peer','message_id','version','source_sha256','cursor'}
    if set(request)-allowed:
        raise ContractError('unexpected_reader_argument')
    return rpc(request)
