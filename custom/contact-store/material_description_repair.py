"""Hermes-operated bounded repair through authorized broker, no model calls."""
import argparse
import json
import uuid
from pathlib import Path
from collections import Counter
from material_description_protocol import call
from material_description_contract import ContractError


def load_receipt(item,root=None):
    from material_description_outcomes import STATE,private_directory,read_json,OutcomeJournalError
    root=Path(root) if root else STATE
    try:
        token=item.get('claim_token')
        if not isinstance(token,str) or str(uuid.UUID(token))!=token:
            raise ContractError('repair_receipt_missing')
        private_directory(root);private_directory(root/'receipts')
        return read_json(root/'receipts'/(token+'.json'))
    except FileNotFoundError:
        raise ContractError('repair_receipt_missing') from None
    except (OutcomeJournalError,ValueError):
        raise ContractError('repair_receipt_permissions_or_identity') from None


def run(*,apply=False,rpc=call,receipt_loader=load_receipt):
    after=0;counts=Counter();errors=Counter();parts=0
    while True:
        page=rpc(dict(action='list_description_repairs',after=after,limit=100))
        items=page['items']
        if not items:break
        for item in items:
            if not apply:counts['eligible_for_review']+=1;continue
            try:
                request=dict(item,action='repair_description')
                if item.get('repair_kind')=='reader':request['action']='repair_reader_description'
                if item.get('repair_kind')=='technical_fields':
                    request.update(action='repair_invalid_description',receipt=receipt_loader(item))
                result=rpc(request)
            except ContractError as exc:
                reason=str(exc)
                errors[reason if reason.isidentifier() and len(reason)<=120 else 'repair_validation_failed']+=1
                continue
            except Exception as exc:
                # Preserve the identity in the database/journal; never retry an
                # uncertain acknowledgement automatically in this invocation.
                return dict(status='acknowledgement_unknown',error_type=type(exc).__name__,
                    counts=dict(counts),errors=dict(errors),parts_reused=parts,model_calls=0)
            counts[result['status']]+=1;parts+=result.get('parts_reused',0)
            if result['status']=='error':
                reason=result.get('error_type','repair_validation_failed')
                errors[reason if isinstance(reason,str) and reason.isidentifier() and len(reason)<=120 else 'repair_validation_failed']+=1
            if result['status']=='draining':return dict(status='paused',counts=dict(counts),parts_reused=parts,model_calls=0)
        after=page['next_after']
    return dict(status=('repaired_with_exceptions' if errors else 'repaired') if apply else 'dry_run',
                counts=dict(counts),errors=dict(errors),parts_reused=parts,model_calls=0)


def main():
    parser=argparse.ArgumentParser()
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--apply',action='store_true');mode.add_argument('--dry-run',action='store_true')
    args=parser.parse_args();result=run(apply=args.apply);print(json.dumps(result))
    return 0 if result['status'] in ('dry_run','repaired') else 2


if __name__=='__main__':raise SystemExit(main())
