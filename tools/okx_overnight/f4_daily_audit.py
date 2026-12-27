"""RESCHEDULE23-only exact audit handoff; pure checks, never a latest reader.

The root caller owns locks, original ledger admission and immutable receipts.
This module cannot publish, fetch, mutate a frontier or grant another Work.
"""
import datetime as dt
import json
import re
from tools.okx_overnight import f4full_manifest as metadata
from tools.okx_overnight.f_finish_budget import require

OLD_PIN='c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b'
NEW_PIN='d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653'
OLD_AUDIT='2faa1a67efa53ae03addab9600630e4f7d3d566e6edfba2857e835494c64584b'
NEW_AUDIT='cccc269d0877d8856d4d5d69e01ff5bc6961e17d3139871ae078364929e3cd38'
POLICY='HMD_F4_RESCHEDULE23_BINANCE_DAILY_AUDIT_PRE_WORK_V1'
AUDIT_RELATIVE='state/audits/binance_daily_matrix_phase_e.json'
AUDIT_PATH='/srv/primus/historical-market-data/'+AUDIT_RELATIVE
MANIFEST_LOCK='/srv/primus/historical-market-data/state/locks/manifest__storage_release.lock'
AUDIT_CAP=65536


def enabled(context_name=None):
    import os
    from tools.okx_overnight import f4r_context as c
    return (os.environ.get(c.KEY) if context_name is None else context_name) in c.RESCHEDULE_CONTEXTS


def stamp(value):
    require(type(value) is str and re.fullmatch(
        r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\+00:00|Z)',value) is not None,
        'F4AUDIT_UNAMBIGUOUS_UTC_SECONDS')
    return dt.datetime.fromisoformat(value.replace('Z','+00:00'))


def compare(old_raw,new_raw,audit_raw,*,now_ms):
    """Full ordered19-dataset diff and independently supplied exact audit bytes."""
    require(type(now_ms) is int and now_ms>0,'F4AUDIT_EXACT_CURRENT_CLOCK')
    old_pin,new_pin=metadata.sha(old_raw),metadata.sha(new_raw)
    diff=metadata.compare(old_raw,new_raw,old_pin=old_pin,new_pin=new_pin)
    old,new=metadata.strict(old_raw),metadata.strict(new_raw)
    require({tuple(p) for p in diff['changed_paths']}==metadata.ALLOWED,
        'F4AUDIT_EXACTLY_BOTH_APPROVED_LEAVES')
    require(stamp(old['updated_at'])<stamp(new['updated_at'])
        <=dt.datetime.fromtimestamp(now_ms/1000,dt.timezone.utc),
        'F4AUDIT_STRICTLY_FORWARD_NOT_FUTURE')
    require(type(audit_raw) is bytes and 0<len(audit_raw)<=AUDIT_CAP
        and metadata.sha(audit_raw)==new['datasets'][5]['audit_sha256'],
        'F4AUDIT_INDEPENDENT_SOURCE_BYTES_AND_HASH')
    audit=json.loads(audit_raw,object_pairs_hook=metadata._pairs,parse_constant=metadata._constant)
    require(type(audit) is dict and audit.get('status')=='pass','F4AUDIT_SOURCE_MUST_PASS')
    return dict(policy=POLICY,diff=diff,source_audit_sha256=metadata.sha(audit_raw),
        source_audit_bytes=len(audit_raw),source_audit_status='pass',
        verified_ms=now_ms,utc_day=now_ms//86400000,work_started=False)


def reconstructed_preimage(old_raw):
    """Explicit reconstruction, not a claim that original c64 bytes were found."""
    from tools.okx_overnight import f4guard_cost_authority as previous
    old=metadata.strict(old_raw)
    old['updated_at']='2026-11-22T01:12:09+00:00'
    old['datasets'][5]['audit_sha256']=OLD_AUDIT
    encoded=json.dumps(old,indent=2,sort_keys=True).encode()
    candidates=[raw for raw in (encoded,encoded+b'\n') if metadata.sha(raw)==OLD_PIN]
    require(len(candidates)==1,'F4AUDIT_EXACT_RECONSTRUCTED_C64_PREIMAGE')
    previous.bridge(old_raw,candidates[0])
    return candidates[0]


def initial_bridge(old_raw,new_raw):
    prior=reconstructed_preimage(old_raw)
    require(metadata.sha(new_raw)==NEW_PIN,'F4AUDIT_EXACT_APPROVED_INITIAL_NEW_PIN')
    diff=metadata.compare(prior,new_raw,old_pin=OLD_PIN,new_pin=NEW_PIN)
    new=metadata.strict(new_raw)
    require({tuple(p) for p in diff['changed_paths']}==metadata.ALLOWED
        and new['updated_at']=='2026-11-23T01:11:50+00:00'
        and new['datasets'][5]['audit_sha256']==NEW_AUDIT,
        'F4AUDIT_EXACT_APPROVED_INITIAL_TWO_LEAVES')
    return diff


def initial_evidence(old_raw,new_raw,audit_raw,*,now_ms):
    initial_bridge(old_raw,new_raw)
    return dict(compare(reconstructed_preimage(old_raw),new_raw,audit_raw,
        now_ms=now_ms),preimage_reconstructed=True,
        reconstruction_source_sha256=metadata.sha(old_raw),canonical_manifest_written=False)


def clean_rows(rows,*,own_token=None):
    """Caller excludes only the independently authenticated historical ACK row."""
    for row in rows:
        if own_token is not None and row['id']==own_token:
            require(row['state']=='PENDING' and row['kind']=='work' and row['actual'] is None,
                'F4AUDIT_ONLY_KNOWN_OWN_METADATA_RESERVATION')
        else:
            require(row['state']=='SETTLED' and row['actual'] is not None,
                'F4AUDIT_NO_LIVE_PENDING_OR_UNKNOWN_ACCOUNTING')
    return True
