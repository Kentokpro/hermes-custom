"""Broker-only archive STT registration and bounded canonical replay."""
from material_description_contract import ContractError
from materials_broker import source
from material_nested_stt_reader import dependency
import material_nested_stt_store as ledger


def resolve(broker,request,row,job,page):
    """Return (reader page, early response). No model capacity is claimed here."""
    part=dependency(page)
    if part is None:
        return page,None
    with broker.connect() as db:
        import material_description_store as descriptions
        if not descriptions.maintenance_open(db):return page,{'status':'draining'}
        current=source(db,request)
        if current['source_sha256']!=row['source_sha256']:
            raise ContractError('source_changed')
        child=ledger.register(db,current,job,page)
        replay=ledger.replay(db,current,page)
        if replay is None:
            return page,ledger.hold(db,current,child)
    supplied=dict(row,_nested_stt_replay=replay)
    with broker.parser_slot(),broker.originals.open(row):
        resumed=broker.reader(supplied,row['original_path'],job['cursor'])
    if not resumed.get('parts') or resumed['parts'][0].get('locator')!=part['locator']:
        raise ContractError('nested_stt_replay_locator_changed')
    return resumed,None


def replay_readonly(broker,row,cursor,page):
    if dependency(page) is None:return page
    with broker.connect() as db:
        replay=ledger.replay(db,row,page)
    if replay is None:return page
    with broker.parser_slot(),broker.originals.open(row):
        return broker.reader(dict(row,_nested_stt_replay=replay),row['original_path'],cursor)
