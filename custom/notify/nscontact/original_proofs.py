"""Ephemeral original-file proofs for one readiness critical section.

Original I/O is collected without a PostgreSQL transaction. The subsequent
locked readiness pass accepts only the exact previously proved identities.
This cache has no fallback, persistence, global state, or model permissions.
"""
from __future__ import annotations

from types import MappingProxyType

from .readiness_material import verify_current_original


def _key(item):
    fields=('owner','peer','message_id','version','source_sha256')
    if not isinstance(item,dict) or set(item)!=set(fields):
        raise ValueError('invalid_original_proof_identity')
    if any(type(item[k]) is not int for k in fields[:4]):
        raise ValueError('invalid_original_proof_identity')
    if item['owner']<=0 or item['peer']==0 or item['message_id']<=0 or item['version']<=0:
        raise ValueError('invalid_original_proof_identity')
    value=item['source_sha256']
    if not isinstance(value,str) or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('invalid_original_proof_identity')
    return tuple(item[k] for k in fields)


class OriginalProofs:
    """Read-only verified identities. An unseen or changed item fails closed."""
    def __init__(self, proofs):
        self._proofs=MappingProxyType(dict(proofs))

    def verify(self,item):
        proof=self._proofs.get(_key(item))
        if proof is None:
            return {'status':'error','original_verified':False,
                    'error':'original_preflight_proof_missing'}
        return dict(proof)


class OriginalProofRecorder:
    def __init__(self):
        self._proofs={}
        self._sealed=False

    def verify(self,item):
        if self._sealed:raise RuntimeError('original_proof_collection_finished')
        key=_key(item)
        proof=verify_current_original(item)
        if (isinstance(proof,dict) and proof.get('status')=='ok'
                and proof.get('original_verified') is True
                and proof.get('version')==item['version']
                and proof.get('source_sha256')==item['source_sha256']):
            # Copy only verification fields; transport/broker metadata is not
            # persisted or used to grant future operations.
            self._proofs[key]={'status':'ok','original_verified':True,
                'version':item['version'],'source_sha256':item['source_sha256']}
        return proof

    def finish(self):
        self._sealed=True
        return OriginalProofs(self._proofs)
