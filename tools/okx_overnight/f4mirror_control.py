"""One metadata-only source-correction registration. No new PREP/WORKER."""
import hashlib
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4mirror as a,f4dated_control as old,f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4mirror_control.py'

def begin():
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4r_authority import immutable_record
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_MIRROR_APPROVED')=='approved','F4MIRROR_EXACT_OWNER')
    a.clock(time.time(),initial=True);root=c.context()['root'];prior=c.CONTROL/a.parent.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4MIRROR_UNUSED_ROOT_AND_STAGE')
    card=old.read(old.REPO/a.DOC);source=old.read(old.REPO/MODULE)
    commit=old.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(old.sha(card)==a.PROPOSAL and old.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and old.call(['git','show',commit+':'+MODULE])==source,'F4MIRROR_COMMITTED_CARD_AND_SOURCE')
    for folder in ('native-128-2g','native-129-1g'):
        f.require(not (prior/folder/'native-start-intent.json').exists(),'F4MIRROR_OLD_UNUSED_NATIVE_BARRED')
    f.require(old.sha(old.read(prior/'native-128-2g/source.zip'))==
        '9a241c4adcbab3d03f5549ffc4089b120261d1df5b6f9b2b3c27763d65a35c3f'
        and not list(prior.glob('full-density-*/*/intent.json')),'F4MIRROR_RETAIN_OLD_ZIP_NO_MATCHING')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4MIRROR_NO_LIVE_MARKET')
    ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    f.require(old.sha(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4MIRROR_SAME_APPROVED_MANIFEST_PIN')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        _,pin=a.parent.pending(db,now_ms=ctl.now())
        f.require(pin==a.OLD_AUTHORITY,'F4MIRROR_EXACT_EXISTING_HOLDS')
        state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None,'F4MIRROR_SHARED_QUIESCENT')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        shared_rows=shared.db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        f.require(all(a.whole_plan()[k]<=a.PREP[k] for k in ('cpu_millis','read_bytes','output_bytes')),
            'F4MIRROR_RETAINED_AND_REMAINING_COMPLETE_PRICE_FITS_EXISTING_PREP')
        root.mkdir(mode=0o700);exclusive_bytes(root/'approved-card.md',card)
        facts=dict(health=health,old_bootstrap_sha256=old.sha(old.read(prior/'resource-wait-bootstrap-retained.json')),
            original_authority_sha256=pin,old_wait_charged_upper_seconds=1792,
            all_prior_reservation_rows_sha256=old.sha(f.encoded(before)),new_financial_reservations=0,
            old_unused_natives_barred=[128,129],replacement_actual_native_starts=2,
            source_correction_upper=dict(cpu_millis=500000,read_bytes=4*f.GIB,output_bytes=128*1024**2),
            full_retained_and_remaining_upper=a.whole_plan(),provider_requests=0)
        exclusive_json(root/'activation-intent.json',facts)
        result=a.install(db,source_commit=commit,source_sha256=old.sha(source),
            retained_sha256=old.sha(f.encoded(facts)),now_ms=ctl.now())
        with f.transaction(shared.db):immutable_record(shared.db,a.TABLE,result['authority'])
        exclusive_json(root/'authority.json',result);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'whole-posted-plan.json',a.whole_plan());exclusive_json(root/'host-names-preflight.json',names)
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json',
                     'metadata-handoff-1.json','retained-metadata-handoff.json','memory-wait-first.json'):
            exclusive_bytes(root/name,old.read(prior/name))
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root);a.pending(db,now_ms=ctl.now())
        f.require(before==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
            and shared_rows==shared.db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4MIRROR_ALL_RESERVATIONS_BYTE_EXACT')
        exclusive_json(root/'activation-result.json',dict(status='SOURCE_CORRECTION_SAME_FOUR_HOLDS_ZERO_GET',
            sha256=result['sha256'],source_commit=commit,old_rows_unchanged=True,shared=state))
    signal.alarm(0);print(json.dumps(dict(status='SOURCE_CORRECTION_SAME_FOUR_HOLDS_ZERO_GET',root=str(root))))

if __name__=='__main__':
    import sys
    if sys.argv[1:]==['begin']:begin()
    elif len(sys.argv)==2:
        from tools.okx_overnight.f4rewindow_control import run
        f.require(a.selected() and sys.argv[1] in a.plan()['actions'],'F4MIRROR_EXACT_APPROVED_ACTION')
        run(sys.argv[1])
    else:raise ValueError('F4MIRROR_EXACT_COMMAND')
