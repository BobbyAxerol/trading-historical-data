"""Additive Nov10 pause/lease authority. Never replace consumed old grants.

No API, data writer or shared manifest mutation; exact metadata-only read pins.
"""
import copy
import hashlib
import json
from pathlib import Path

from .numeric_archive import ArchiveError,sha

NAME='checkpoint-orchestration-20261110'
LEASE=dict(max_new_files=2,soft_wall_seconds=1800)


class CheckpointLeaseYield(ArchiveError):pass
class CheckpointPause(ArchiveError):pass


def metadata_pin(previous,current,audit):
    before=json.loads(previous);after=json.loads(current);proof=json.loads(audit)
    expected=copy.deepcopy(before)
    left=next(x for x in expected['datasets'] if x['dataset_id']=='binance_daily_matrix')
    right=next(x for x in after['datasets'] if x['dataset_id']=='binance_daily_matrix')
    left['audit_sha256']=right['audit_sha256'];expected['updated_at']=after['updated_at']
    if (expected!=after or hashlib.sha256(audit).hexdigest()!=right['audit_sha256']
            or proof.get('status')!='pass' or proof.get('errors')):
        raise ArchiveError('only validated existing Binance auditSHA/updated_at may change')
    return hashlib.sha256(current).hexdigest()


def apply_orchestration(ledger,output,binding):
    output=Path(output);path=output/(NAME+'.json');key='approved_checkpoint_orchestration_sha256'
    if not path.exists():
        if key in ledger.state:raise ArchiveError('consumed checkpoint grant missing')
        return ledger
    if path.is_symlink():raise ArchiveError('checkpoint grant symlink')
    grant=json.loads(path.read_text());grant_sha=sha(path)
    required={NAME+'/'+n for n in ('source.zip','bootstrap.py','source-tests.json','settled-ledger.json','manifest-base.json')}
    if (grant.get('status')!='OWNER_APPROVED_CHECKPOINT_VOLUME_20261110'
            or grant.get('original_plan_sha256')!=binding or grant.get('lease')!=LEASE
            or set(grant.get('evidence_sha256',{}))!=required
            or ledger.state.get(key,grant_sha)!=grant_sha):
        raise ArchiveError('checkpoint authority/binding/lease changed')
    for rel,expected in grant['evidence_sha256'].items():
        p=output/rel
        if p.is_symlink() or sha(p)!=expected:raise ArchiveError('checkpoint evidence changed: '+rel)
    base=output/NAME
    tests=json.loads((base/'source-tests.json').read_text())
    if (not tests.get('passed') or tests.get('skipped') or tests.get('errors') or tests.get('failures')
            or tests.get('tests',0)<60 or tests.get('source_sha256')!=sha(base/'source.zip')):
        raise ArchiveError('matching-source pause/lease tests required')
    settled=json.loads((base/'settled-ledger.json').read_text())
    if (settled['status']!='STOPPED' or settled['attempts']!=2
            or settled['packet_sha256']!=binding
            or any(ledger.state[k]<settled[k] for k in ('cpu_seconds','wall_seconds','expanded_bytes','attempts'))
            or any(ledger.state['completed'].get(k)!=v for k,v in settled['completed'].items())):
        raise ArchiveError('lost checkpoint or reset settled resources')
    previous=(base/'manifest-base.json').read_bytes()
    if hashlib.sha256(previous).hexdigest()!=ledger.packet['manifest_sha256']:
        raise ArchiveError('checkpoint base must match prior consumed read authority')
    hashes=[]
    for sequence,p in enumerate(sorted(base.glob('pin-*.json')),1):
        if p.name!=f'pin-{sequence:04d}.json':raise ArchiveError('read-pin chain gap')
        pin=json.loads(p.read_text());folder=base/f'pin-{sequence:04d}'
        if (pin.get('previous_manifest_sha256')!=hashlib.sha256(previous).hexdigest()
                or set(pin.get('evidence_sha256',{}))!={'previous-manifest.json','manifest.json','audit.json'}):
            raise ArchiveError('metadata read-pin predecessor/evidence mismatch')
        for name,digest in pin['evidence_sha256'].items():
            if (folder/name).is_symlink() or sha(folder/name)!=digest:
                raise ArchiveError('metadata read-pin evidence changed')
        if (folder/'previous-manifest.json').read_bytes()!=previous:
            raise ArchiveError('metadata read-pin chain bytes changed')
        current=(folder/'manifest.json').read_bytes()
        if metadata_pin(previous,current,(folder/'audit.json').read_bytes())!=pin['manifest_sha256']:
            raise ArchiveError('metadata read-pin hash mismatch')
        previous=current;hashes.append(sha(p))
    consumed=ledger.state.get('checkpoint_read_pins',[])
    if hashes[:len(consumed)]!=consumed:raise ArchiveError('consumed read-pin changed/removed')
    ledger.state[key]=grant_sha;ledger.state['checkpoint_read_pins']=hashes
    ledger.packet=copy.deepcopy(ledger.packet)
    ledger.packet.update(manifest_sha256=hashlib.sha256(previous).hexdigest(),
        checkpoint_lease=dict(LEASE),checkpoint_orchestration_sha256=grant_sha)
    return ledger


def pause_guard(output,packet):
    request=Path(output)/'checkpoint-pause.request.json'
    if not request.exists():return
    if (request.is_symlink() or request.stat().st_size>4096
            or json.loads(request.read_text())!=dict(reason='OWNER_REQUESTED',
                grant_sha256=packet['checkpoint_orchestration_sha256'])):
        raise ArchiveError('invalid checkpoint pause request')
    raise CheckpointPause('OWNER_REQUESTED_CHECKPOINT_PAUSE')
