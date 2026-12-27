"""Read-only origin bridge; OLD evidence keeps its original manifest identity.

This authenticates the existing approved transitive bridge, not a new pin,
execution grant, exact OLD byte diff, settlement or publication. The caller
still has to prove the unchanged physical OLD inode inventory.
"""
import hashlib
import json
import sqlite3

from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded

SCHEMA='HMD_F4_INITIAL_CANONICAL_BRIDGED_ORIGIN_V1'
OLD_SCHEMA='HMD_F4_INITIAL_CANONICAL_INODE_ORIGIN_V1'
BRIDGE_KEYS={'schema','predecessor_sha256','retained_de00_to_1e1_reconciliation_sha256',
    'approved_old_pin','approved_read_pin','changed_paths','six_entries_sha256',
    'old_1e1_bytes_recovered','limitation'}
ORIGIN_KEYS={'schema','manifest_sha256','metadata_sha256','nodes',
    'payload_bytes_read','unrelated_store_scanned'}
WRAPPER_KEYS={'schema','manifest_sha256','approved_old_manifest_sha256',
    'manifest_bridge_sha256','bridge_authority_sha256','old_origin_sha256','old_origin'}


def sha(raw):return hashlib.sha256(raw).hexdigest()


def checked_bridge(raw,*,expected_sha256,old_pin,read_pin):
    require(type(raw) is bytes and len(raw)<=65536 and sha(raw)==expected_sha256,
        'F4_ORIGIN_EXACT_APPROVED_BRIDGE_BYTES')
    value=json.loads(raw)
    require(type(value) is dict and set(value)==BRIDGE_KEYS
        and value['schema']=='HMD_F4R_TRANSITIVE_MANIFEST_BRIDGE_V1'
        and old_pin!=read_pin and value['approved_old_pin']==old_pin
        and value['approved_read_pin']==read_pin and value['old_1e1_bytes_recovered'] is False
        and value['limitation']=='TRANSITIVE_RETAINED_PROOF_NOT_INVENTED_EXACT_1E1_BYTE_DIFF',
        'F4_ORIGIN_SEPARATE_OLD_AND_APPROVED_READ_PINS')
    from tools.okx_overnight.f_finish_budget import digest
    for key in ('predecessor_sha256','retained_de00_to_1e1_reconciliation_sha256','six_entries_sha256'):
        digest(value[key])
    return value


def wrap(old_origin,proof):
    require(type(old_origin) is dict and set(old_origin)==ORIGIN_KEYS
        and old_origin['schema']==OLD_SCHEMA
        and old_origin['manifest_sha256']==proof['old_pin']
        and old_origin['payload_bytes_read']==0 and old_origin['unrelated_store_scanned'] is False
        and sha(encoded(old_origin))==proof['old_origin_sha256'],
        'F4_ORIGIN_ORIGINAL_REGISTERED_OLD_EVIDENCE_NOT_RELABELLED')
    return dict(schema=SCHEMA,manifest_sha256=proof['read_pin'],
        approved_old_manifest_sha256=proof['old_pin'],manifest_bridge_sha256=proof['bridge_sha256'],
        bridge_authority_sha256=proof['authority_sha256'],old_origin_sha256=proof['old_origin_sha256'],
        old_origin=old_origin)


def unwrap(body,proof):
    require(type(body) is dict and set(body)==WRAPPER_KEYS and body['schema']==SCHEMA,
        'F4_ORIGIN_EXACT_BRIDGED_WRAPPER')
    old=body['old_origin']
    require(body==wrap(old,proof),'F4_ORIGIN_BRIDGE_AND_AUTHORITY_STILL_IDENTICAL')
    return old


def runtime_proof(storage,read_pin,*,guard,charge=None,verify_current,root_override=None):
    """Read existing immutable authority/bridge only; never create or advance DBs.

    Initial capture verifies the actual current manifest. Own-CAS reuse keeps
    the original approved anchor, not a newly discovered current manifest;
    its caller must independently enforce the own-publication CAS chain.
    """
    from tools.okx_overnight import f4_production18 as packet,f4r_authority as r
    from tools.okx_overnight.f_finish_activation import read
    from tools.okx_overnight.f_finish_f4_ongoing import ELIGIBLE
    require(packet.CONTEXT and read_pin==r.MANIFEST,'F4_ORIGIN_EXPLICIT_CONTEXT_READ_PIN')
    guard()
    def bounded(path,cap):
        guard()
        if charge is not None:charge('read_bytes',min(path.stat().st_size,cap+1))
        raw=read(path,cap);guard();return raw
    ledger=packet.activation.RUN/'budget.sqlite'
    with sqlite3.connect(ledger.as_uri()+'?mode=ro',uri=True,timeout=0) as db:
        db.execute('PRAGMA query_only=ON')
        authority,authority_pin=r.authority(db)
    root=packet.ROOT
    if root_override is not None:
        from tools.okx_overnight import f4r_context
        require(packet.CONTEXT['name'] in (*f4r_context.GAP_CONTEXTS,f4r_context.COST_NAME,*f4r_context.UNION_CONTEXTS)
            and root_override==packet.activation.RUN/'f4-pin-contract-final-20261120-v1',
            'F4GAP_ONLY_EXACT_RETAINED_TRANSITIVE_BRIDGE_ROOT')
        root=root_override
    bridge_raw=bounded(root/'manifest-bridge.json',65536)
    bridge=checked_bridge(bridge_raw,expected_sha256=authority['manifest_bridge_sha256'],
        old_pin=r.OLD_MANIFEST,read_pin=read_pin)
    registration=bounded(packet.activation.RUN/'f4-stage-1/canary/registration.json',65536)
    require(sha(registration)==r.OLD_REGISTRATION,'F4_ORIGIN_EXACT_REGISTERED_OLD_ORIGIN')
    original=json.loads(registration)
    require(original['manifest_sha256']==r.OLD_MANIFEST,'F4_ORIGIN_REGISTRATION_OLD_PIN')
    if verify_current:
        current=bounded(storage/'_primus_metadata/release_manifest.json',4*1024**2)
        require(sha(current)==read_pin,'F4_ORIGIN_CURRENT_PIN_NOT_MUTABLE_LATEST')
        entries={v['dataset_id']:v for v in json.loads(current)['datasets'] if v['dataset_id'] in ELIGIBLE}
        require(len(entries)==6 and sha(encoded(entries))==bridge['six_entries_sha256'],
            'F4_ORIGIN_SIX_APPROVED_ENTRIES_UNCHANGED')
    guard()
    return dict(old_pin=r.OLD_MANIFEST,read_pin=read_pin,bridge_sha256=sha(bridge_raw),
        authority_sha256=authority_pin,old_origin_sha256=original['canonical_origin_sha256'])
