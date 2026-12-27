"""Keep original OLD inode evidence separate from the new exact read bridge."""
import hashlib
import json
from pathlib import Path
import sqlite3
from tools.okx_overnight import f4full_authority as a, f4full_manifest as metadata
from tools.okx_overnight import f4r_context as c, f4_origin_bridge as old
from tools.okx_overnight.f_finish_budget import require


def runtime_proof(storage,read_pin,*,guard,charge=None,verify_current):
    from tools.okx_overnight import f4_production18 as packet
    cost=bool(c.context() and c.context()['name'] in (c.COST_NAME,*c.QUALIFIED_OLD_CONTEXTS))
    gap=bool(c.context() and c.context()['name'] in c.GAP_CONTEXTS) or cost
    policy=c.authority_module(c.context()['name']) if gap else a
    require(c.context() and c.context()['name'] in (*c.UNIVERSE_CONTEXTS,c.COST_NAME,*c.QUALIFIED_OLD_CONTEXTS) and read_pin==policy.MANIFEST,
        'F4FULL_ORIGIN_EXPLICIT_APPROVED_READ_ANCHOR')
    selected=policy
    if cost:
        from tools.okx_overnight import f4gap_authority as policy
    guard()
    def bounded(path,cap):
        guard()
        if charge is not None:charge('read_bytes',min(path.stat().st_size,cap+1))
        raw=packet.read(path,cap);guard();return raw
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        authority,pin=c.authority_module(c.context()['name']).authority(db)
        if cost:authority,gap_pin=policy.authority(db)
        if gap:previous_authority,previous_pin=policy.parent.authority(db)
        if c.context() and c.context()['name']==c.FIT_NAME:
            previous_authority,previous_pin=policy.parent.parent.authority(db)
    root=(c.CONTROL/'f4-pin-contract-final-20261120-v1') if gap else packet.ROOT
    new_current=None;new_bridge=None
    if gap:
        bridge_root=(c.CONTROL/policy.ROOT_NAME) if cost else packet.ROOT
        new_bridge=bounded(bridge_root/'manifest-bridge.json',65536)
        previous_bytes=bounded(bridge_root/'previous-read-manifest.json',metadata.MAX_BYTES)
        new_current=bounded(bridge_root/'read-manifest.json',metadata.MAX_BYTES)
        require(hashlib.sha256(new_bridge).hexdigest()==authority['manifest_bridge_sha256']
            and json.loads(new_bridge)==metadata.compare(previous_bytes,new_current,
                old_pin=policy.OLD_MANIFEST,new_pin=policy.MANIFEST),
            'F4GAP_EXACT_APPROVED_SECOND_METADATA_BRIDGE_NO_REPIN')
    raw=bounded(root/'initial-metadata-bridge.json',65536)
    require(hashlib.sha256(raw).hexdigest()==(previous_authority if gap else authority)['manifest_bridge_sha256'],
        'F4FULL_ORIGIN_AUTHENTICATED_EXACT_INITIAL_METADATA_BRIDGE')
    previous=bounded(root/'previous-read-manifest.json',metadata.MAX_BYTES)
    current=bounded(root/'read-manifest.json',metadata.MAX_BYTES)
    expected=metadata.compare(previous,current,old_pin=a.OLD_MANIFEST,new_pin=a.MANIFEST,initial=True)
    require(json.loads(raw)==expected,'F4FULL_ORIGIN_FULL_RETAINED_OLD_NEW_BYTES_NOT_SIX_ONLY')
    # Authenticate the complete earlier transitive proof without pretending
    # its old pin/authority are this successor's metadata transition.
    # The oldest proof helper only consumes manifest-bridge.json from its
    # selected packet root. The source-gap root stores its NEW exact bridge
    # separately; authenticate the same transitive record from its old root.
    proof=old.runtime_proof(Path(storage),a.OLD_MANIFEST,guard=guard,charge=charge,
        verify_current=False,**(dict(root_override=root) if gap else {}))
    if verify_current:
        actual=bounded(Path(storage)/'_primus_metadata/release_manifest.json',metadata.MAX_BYTES)
        if cost:selected.bridge(new_current,actual)
        else:require(actual==(new_current if gap else current),'F4FULL_ORIGIN_CURRENT_CANONICAL_MATCHES_APPROVED_ANCHOR')
    return dict(proof,read_pin=read_pin,authority_sha256=pin,
        bridge_sha256=hashlib.sha256(raw if not gap else raw+new_bridge).hexdigest())
