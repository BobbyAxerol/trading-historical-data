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
    require(c.context() and c.context()['name'] in c.UNIVERSE_CONTEXTS and read_pin==a.MANIFEST,
        'F4FULL_ORIGIN_EXPLICIT_APPROVED_READ_ANCHOR')
    guard()
    def bounded(path,cap):
        guard()
        if charge is not None:charge('read_bytes',min(path.stat().st_size,cap+1))
        raw=packet.read(path,cap);guard();return raw
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        authority,pin=c.authority_module(c.context()['name']).authority(db)
    raw=bounded(packet.ROOT/'initial-metadata-bridge.json',65536)
    require(hashlib.sha256(raw).hexdigest()==authority['manifest_bridge_sha256'],
        'F4FULL_ORIGIN_AUTHENTICATED_EXACT_INITIAL_METADATA_BRIDGE')
    previous=bounded(packet.ROOT/'previous-read-manifest.json',metadata.MAX_BYTES)
    current=bounded(packet.ROOT/'read-manifest.json',metadata.MAX_BYTES)
    expected=metadata.compare(previous,current,old_pin=a.OLD_MANIFEST,new_pin=a.MANIFEST,initial=True)
    require(json.loads(raw)==expected,'F4FULL_ORIGIN_FULL_RETAINED_OLD_NEW_BYTES_NOT_SIX_ONLY')
    # Authenticate the complete earlier transitive proof without pretending
    # its old pin/authority are this successor's metadata transition.
    proof=old.runtime_proof(Path(storage),a.OLD_MANIFEST,guard=guard,charge=charge,verify_current=False)
    if verify_current:
        actual=bounded(Path(storage)/'_primus_metadata/release_manifest.json',metadata.MAX_BYTES)
        require(actual==current,'F4FULL_ORIGIN_CURRENT_CANONICAL_MATCHES_APPROVED_ANCHOR')
    return dict(proof,read_pin=read_pin,authority_sha256=pin,
        bridge_sha256=hashlib.sha256(raw).hexdigest())
