"""One approved corrective PREP, in the original finite/shared ledgers."""
import hashlib
import json
import os
import resource
import sqlite3
import time
from tools.okx_overnight import f4fit_authority as a, f4gap_authority as old
from tools.okx_overnight import f_finish_activation as activation, f_finish_budget as finite
from tools.okx_overnight import f4r_context as c, f4r_stop, n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

ROOT=activation.RUN/a.ROOT_NAME
OLD=activation.RUN/old.ROOT_NAME
SHARED=activation.RUN/'f4-shared'
def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=131072):return activation.read(path,cap)
def doc(path):return json.loads(read(path))
def now():return int(time.time()*1000)
def original_db():
    db=sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,
        isolation_level=None,timeout=0)
    db.execute('PRAGMA synchronous=FULL');return db


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4gap_control, f4now_day
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60))
    assert os.getuid()==os.geteuid()==1000 and c.context()['name']==c.FIT_NAME
    assert os.environ.get('PRIMUS_HMD_F4_FIT_ACCOUNTING_APPROVED')=='approved'
    assert a.FIRST<=time.time()<a.PREP_END-180 and not ROOT.exists() and not c.context()['stage'].exists()
    card=read(activation.REPO/a.DOC);assert sha(card)==a.PROPOSAL
    assert f4gap_control.git('show',a.CARD_COMMIT+':'+a.DOC)==card
    name='tools/okx_overnight/f4fit_control.py';source=read(activation.REPO/name)
    assert f4gap_control.git('show','HEAD:'+name)==source
    health=f4gap_control.common();terminal=f4gap_control.quiescent()
    closeout=read(OLD/'fit-stop-closeout.json');assert sha(closeout)==a.PREDECESSOR_CLOSEOUT
    baseline=doc(OLD/'activation-intent.json')['finite_before']['charged']
    assert (baseline['requests'],baseline['response_bytes'])==(11,191668)
    manifest=read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    assert sha(manifest)==a.MANIFEST
    bridge=read(OLD/'manifest-bridge.json')
    old_authority=doc(OLD/'authority.json')
    assert sha(bridge)==old_authority['authority']['manifest_bridge_sha256']
    proof=dict(closeout_sha256=sha(closeout),old_terminal=terminal,
        original_before_network=dict(requests=11,response_bytes=191668),health=health)
    with original_db() as db:
        before=finite.status(db,binding=a.BINDING,now_ms=now());a.closed_old(db)
        assert before['pending']==0 and before['stop_reason'] is None
        with daily.DailyLedger(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
            prior=shared.report(now_ms=now())
            assert prior['pending_reservations']==0 and prior['stop_reason'] is None
            ROOT.mkdir(mode=0o700)
            for name,raw in [('approved-card.md',card),('predecessor-closeout.json',closeout),
                    ('read-manifest.json',manifest),('manifest-bridge.json',bridge),
                    ('previous-read-manifest.json',read(OLD/'previous-read-manifest.json'))]:
                exclusive_bytes(ROOT/name,raw)
            exclusive_json(ROOT/'predecessor-proof.json',proof)
            exclusive_json(ROOT/'activation-intent.json',dict(profile=profile,finite_before=before,
                shared_before=prior,planning_start_epoch=a.FIRST,source_sha256=sha(source),
                provider_requests=0,market_started=False))
            receipt=a.install(db,proposal_raw=card,source_sha256=sha(source),
                predecessor_proof_sha256=sha(read(ROOT/'predecessor-proof.json')),
                manifest_bridge_sha256=sha(bridge),now_ms=now())
            exclusive_json(ROOT/'authority.json',receipt)
            finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
                source_sha=sha(source),budget=a.PREP,now_ms=now(),temp_peak_bytes=4*finite.GIB)
            f4now_day.install(shared.db,receipt)
            limits=daily.costs(**dict(a.PREP,requests=0,response_bytes=0),
                wall_millis=(a.PREP_END-a.FIRST)*1000)
            lease=shared.reserve(kind='work',cycle=sha(b'F4-FIT-FINAL-PREP-20261121'),
                item=sha(b'WHOLE-CORRECTIVE-PREP-NO-MARKET'),limits=limits,now_ms=now())
            exclusive_json(ROOT/'shared-prep-reservation.json',dict(lease=lease,
                inclusive_start_epoch=a.FIRST,original_finite_prep_token=a.TOKEN))
            exclusive_json(ROOT/'activation-result.json',dict(status='PREP_RESERVED_NO_MARKET',
                finite=finite.status(db,binding=a.BINDING,now_ms=now()),shared=shared.report(now_ms=now())))
    print(json.dumps(dict(status='FIT_ACCOUNTING_PREP_RESERVED_NO_MARKET',root=str(ROOT))))


def settle_shared_preparation(shared):
    value=doc(ROOT/'shared-prep-reservation.json');lease=value['lease']
    row=shared.db.execute('SELECT state,reserved FROM reservations WHERE id=?',(lease['token'],)).fetchone()
    assert row is not None and row['state']=='PENDING' and json.loads(row['reserved'])==lease['limits']
    actual=daily.costs(**dict(a.PREP,requests=0,response_bytes=0),wall_millis=now()-a.FIRST*1000)
    state=shared.report(now_ms=now())
    result=shared.settle(lease['token'],actual=actual,growth_bytes=state['growth_highwater_bytes'],now_ms=now())
    exclusive_json(ROOT/'shared-prep-settlement.json',dict(result=result,actual=actual,
        conservative_full_envelope=True,network_separately_charged=True))


def actual_prep(db):
    row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
    assert row is not None
    return dict(a.PREP,requests=row[0],response_bytes=row[1])


if __name__=='__main__':
    import sys
    assert sys.argv[1:]==['begin']
    begin()
