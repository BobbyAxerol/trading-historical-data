"""Read-only card admission; consumed authority is a STOP, not a retry grant.

No activation, ledger amendment/reservation/settlement, network, subprocess,
container, publication or scheduler side effects. The only writer is an
explicitly requested append-only refusal receipt under the approved new root.
"""
import hashlib
import json
import sqlite3
import time
from pathlib import Path
from tools.okx_overnight import f4union_authority as predecessor
from tools.okx_overnight import f4fit_authority as market, f_finish_budget as finite
from tools.okx_overnight import f4r_context, f4r_stop

DOC='OKX_F4_COMMISSIONING_COMPLETION_PROPOSAL_20261122.md'
PROPOSAL='6ab0bb3beaa385367090d5a6db91e5ba922a1c9421b48b361774b55c00e69c81'
FIRST=1795331851
PREP_END=FIRST+10800
DEADLINE=1795417200
ROOT_NAME='f4-commissioning-completion-20261122-v1'
CLOSEOUT='7ccd17b45266d6a7ce59a8757f5ebfb0cfa03f85297efee46957b368c6acedaa'
FAILED_CLOSEOUT='1838d44990aaadf727be4a3a21a93857f08115df2434a3b0c3c2de5b8a7cd63d'
MANIFEST=predecessor.MANIFEST
BASELINE=finite.costs(cpu_millis=198490367,read_bytes=3344175838516,
    output_bytes=148702756864,requests=91,response_bytes=462893)
PREP_OBLIGATION=finite.costs(cpu_millis=4500000,read_bytes=64*finite.GIB,
    output_bytes=2*finite.GIB)
FAILURE='CARD_UNUSED_ORIGINAL_MARKET_TOKEN_IS_ALREADY_CONSUMED'


def sha(raw):return hashlib.sha256(raw).hexdigest()


def read(path,maximum=131072):
    path=Path(path)
    finite.require(path.is_absolute() and path.resolve()==path and path.is_file()
        and 0<path.stat().st_size<=maximum,'F4COMMISSION_BOUNDED_PHYSICAL_METADATA')
    with path.open('rb') as stream:raw=stream.read(maximum+1)
    finite.require(len(raw)<=maximum,'F4COMMISSION_METADATA_READ_CAP')
    return raw


def original_token_gate(row):
    """Card section9 explicitly says STOP if the original token was used."""
    return dict(status='STOP_RETAINED' if row is not None else 'UNUSED_TOKEN_ONLY_NOT_ADMISSION',
        reason=FAILURE if row is not None else None,
        original_token=market.WORKER_TOKEN,used=row is not None,
        original_row=row,market_authorized=False)


def readonly(path):
    db=sqlite3.connect(Path(path).as_uri()+'?mode=ro',uri=True,isolation_level=None,timeout=0)
    db.execute('PRAGMA query_only=ON')
    return db


def inspect(*,repo,control,storage,now_ms):
    finite.require(FIRST*1000<=now_ms<DEADLINE*1000,'F4COMMISSION_FIXED_ORIGINAL_CLOCK')
    card=read(repo/DOC);finite.require(sha(card)==PROPOSAL,'F4COMMISSION_EXACT_APPROVED_CARD')
    closed=read(control/predecessor.ROOT_NAME/'completion.json')
    finite.require(sha(closed)==CLOSEOUT,'F4COMMISSION_PINNED_OFFLINE_COMPLETION')
    completed=json.loads(closed)
    finite.require(completed['outcome']=='PASS' and completed['finite']['pending']==0
        and completed['status']=='PASS_OFFLINE_ONLY_NOT_COMMISSIONED',
        'F4COMMISSION_OFFLINE_PASS_NOT_MARKET_AUTHORITY')
    failed=read(control/market.ROOT_NAME/'failure-closeout.json')
    finite.require(sha(failed)==FAILED_CLOSEOUT,'F4COMMISSION_RETAINED_STAGE8_CLOSEOUT')
    manifest=read(storage/'_primus_metadata/release_manifest.json',4*1024**2)
    finite.require(sha(manifest)==MANIFEST,'F4COMMISSION_NO_EXTERNAL_MANIFEST_REPIN')
    db=readonly(control/'budget.sqlite')
    try:
        predecessor.authority(db)
        finite.require(finite._totals(db)==BASELINE,'F4COMMISSION_EXACT_RETAINED_BASELINE')
        pending=db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]
        finite.require(pending==0,'F4COMMISSION_NO_UNSETTLED_ORIGINAL_LEASE')
        cursor=db.execute('SELECT * FROM reservations WHERE token=?',(market.WORKER_TOKEN,))
        raw=cursor.fetchone();row=None if raw is None else dict(zip([v[0] for v in cursor.description],raw))
        count=db.execute("SELECT count(*) FROM reservations WHERE stage='F4' AND kind='WORKER'").fetchone()[0]
    finally:db.close()
    shared=readonly(control/'f4-shared/ledger.sqlite')
    try:
        shared.row_factory=sqlite3.Row
        pending_shared=shared.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]
        finite.require(pending_shared==0,'F4COMMISSION_NO_SHARED_PENDING')
        meta=shared.execute('SELECT * FROM meta WHERE id=1').fetchone()
        active=f4r_stop.active_reason(shared,meta)
        finite.require(active is None,'F4COMMISSION_NO_ACTIVE_UNACKNOWLEDGED_STOP')
    finally:shared.close()
    gate=original_token_gate(row)
    return dict(schema='HMD_F4_COMMISSIONING_ADMISSION_READONLY_V1',**gate,
        proposal_sha256=PROPOSAL,first_epoch=FIRST,prep_end_epoch=PREP_END,
        deadline_epoch=DEADLINE,observed_ms=now_ms,manifest_sha256=sha(manifest),
        predecessor_closeout_sha256=CLOSEOUT,failed_stage8_closeout_sha256=FAILED_CLOSEOUT,
        old_worker_starts=count,finite_pending=pending,shared_pending=pending_shared,
        baseline_charged=BASELINE,card_prep_conservative_obligation=PREP_OBLIGATION,
        new_prep_ledger_posted=False,actual_prep_total='UNKNOWN_NOT_ZERO',
        planning_minimum_included=dict(cpu_millis=200000,read_bytes=256*1024**2,output_bytes=8*1024**2),
        obligation_is_not_a_refund_or_a_second_grant=True,
        predecessor_debits_unchanged=True,market_GET=0,renewal_GET=0,container_starts=0,
        publication=False,updater_enabled=False,source_integration_activated=False)


def main():
    import argparse
    parser=argparse.ArgumentParser();parser.add_argument('--record-refusal',action='store_true')
    args=parser.parse_args()
    from tools.okx_overnight import f_finish_activation as activation
    value=inspect(repo=activation.REPO,control=f4r_context.CONTROL,
        storage=activation.PHYSICAL/'storage',now_ms=int(time.time()*1000))
    if args.record_refusal:
        finite.require(value['status']=='STOP_RETAINED','F4COMMISSION_ONLY_RECORD_ACTUAL_REFUSAL')
        from tools.okx_overnight.authority import exclusive_json
        root=f4r_context.CONTROL/ROOT_NAME
        finite.require(not root.exists(),'F4COMMISSION_NO_OVERWRITE_OR_CLOCK_RESET')
        root.mkdir(mode=0o700)
        exclusive_json(root/'admission-refusal.json',value)
    print(json.dumps(value,sort_keys=True))


if __name__=='__main__':main()
