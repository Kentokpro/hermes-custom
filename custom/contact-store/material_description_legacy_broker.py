"""Broker-only source-locked entry points for reviewed legacy repair and BIN policy."""
from material_description_contract import ContractError
from materials_broker import source


def repair_legacy_contract(broker,request):
    import material_description_legacy_recovery as legacy
    if type(request.get('apply',False)) is not bool:
        raise ContractError('invalid_legacy_recovery_apply')
    with broker.connect() as db:
        row=source(db,request)
        pin=legacy.PINS.get(row['message_id'])
        if not pin or request.get('claim_token')!=pin['claim_token']:
            raise ContractError('legacy_recovery_not_reviewed')
        with broker.originals.open(row):
            proof=legacy.service_proof() if pin['receipt_sha256'] is None else None
            return legacy.repair(db,row,request.get('receipt'),worker_proof=proof,
                apply=request.get('apply',False),
                expected_repair_sha256=request.get('expected_repair_sha256'))


def exclude_binary(broker,request):
    import material_binary_exclusion as policy
    if type(request.get('apply',False)) is not bool:
        raise ContractError('invalid_binary_exclusion_apply')
    if 'diagnostic' in request or 'original_verified' in request:
        raise ContractError('binary_exclusion_untrusted_diagnostic')
    from material_description_reader import diagnose_isolated
    with broker.connect() as db:
        row=source(db,request)
        if row['message_id'] not in policy.PINS:
            raise ContractError('binary_exclusion_source_not_reviewed')
    with broker.parser_slot(),broker.originals.open(row):
        diagnostic=diagnose_isolated(row,row['original_path'],
            python_executable='/opt/hermes_ext/document-parser/.venv/bin/python')
    with broker.connect() as db:
        current=source(db,request)
        if current!=row:
            raise ContractError('source_changed')
        with broker.originals.open(current):
            return policy.exclude(db,current,diagnostic,original_verified=True,
                apply=request.get('apply',False),
                expected_repair_sha256=request.get('expected_repair_sha256'))
