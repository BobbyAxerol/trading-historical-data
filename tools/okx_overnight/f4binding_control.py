"""Append-only activation after complete retained-cost and calendar screens."""
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4binding_repair as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4binding_control.py'

def retained_accounting():
    """Authenticate every posted action, including STOP and unused frozen pin."""
    facts={};plan=a.plan();old=c.CONTROL/a.parent.BASE_ROOT;corrected=c.CONTROL/a.CORRECTED_ROOT
    for root,label in ((old,'initial'),(corrected,'corrective')):
        f.require(common.doc(root/'STOP.json')['status']=='STOP_RETAINED','F4BIND_OLD_STOP_RETAINED')
        intents=sorted(root.glob('action-*-intent.json'))
        f.require([p.name for p in intents]==['action-freeze_a-intent.json'],'F4BIND_EXACT_OLD_ACTIONS')
        intent=common.doc(intents[0]);result=common.doc(root/'action-freeze_a-result.json')
        cap=plan['retained_posted'][label+'_freeze']
        f.require(intent['upper']==result['charged_upper']==cap,'F4BIND_FULL_POSTED_FREEZE_NO_REFUND')
        f.require(not list(root.glob('native-*-*g/native-start-intent.json'))
            and not list(root.glob('full-density-*/*/intent.json'))
            and not (root/'renewal').exists(),'F4BIND_NO_CONSUMED_START_OR_RENEWAL')
        for path in (root/'STOP.json',root/'authority.json',intents[0],root/'action-freeze_a-result.json'):
            facts[str(path.relative_to(c.CONTROL))]=common.sha(common.read(path))
    f.require(common.doc(old/'planning-posted.json')['upper']==plan['retained_posted']['planning'],
        'F4BIND_FULL_OLD_PLANNING_UPPER')
    memory=common.doc(corrected/'memory-wait-first.json')
    f.require(memory['total_wait_wall_cap']==1800,'F4BIND_STOPPED_WAIT_FULL_UPPER')
    f.require(common.sha(common.read(corrected/'authority.json'))==a.CORRECTED_RECEIPT
        and common.sha(common.read(corrected/'native-114-2g/source.zip'))==a.FORFEITED_ZIP
        and common.sha(common.read(corrected/'native-114-2g/config.json'))==a.FORFEITED_CONFIG,
        'F4BIND_OLD_WITNESS_ZIP_CONFIG_UNCHANGED')
    return dict(retained=facts,full_posted_plan=plan,no_hold_refund=True,
        native114_115_forfeited=True,provider_requests=0)

def begin():
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4single_control import forecast,retained
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4BIND_EXACT_OWNER_CONTEXT')
    stamp=time.time();a.clock(stamp)
    f.require(stamp<a.SOURCE_PREP_END and stamp+a.remaining(stamp)<a.PREP_END,
        'F4BIND_FULL_REMAINING_CLOCK_NO_NEW_WINDOW')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4BIND_ONE_NEW_ROOT_STAGE_UNUSED')
    card=common.read(repo/a.DOC);source=common.read(repo/MODULE)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(common.sha(card)==a.PROPOSAL and common.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and common.call(['git','show',commit+':'+MODULE])==source,'F4BIND_COMMITTED_EXACT_CARD_SOURCE')
    amendment=common.read(repo/a.CLOCK_DOC)
    f.require(common.sha(amendment)==a.CLOCK_SHA256
        and common.call(['git','show',a.CLOCK_COMMIT+':'+a.CLOCK_DOC])==amendment,
        'F4BIND_EXACT_OWNER_CLOCK_AMENDMENT')
    accounting=retained_accounting();ancestors=retained()
    # Reuse only stopped ancestor receipts as a FORECAST, never certify new ZIP.
    prices=common.doc(c.CONTROL/a.PREDECESSOR_ROOT/'pre-renewal-qualified-prices.json')
    names=f4full_measure.preflight_names();host=ctl.activation.host();health=a.health()
    f.require(common.sha(common.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
        ==a.MANIFEST,'F4BIND_NO_MANIFEST_REPIN')
    with ctl.original_db() as db:
        a.parent.hold_rows(db)
        shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
        packed=forecast(prices,shared,now_ms=ctl.now(),prep_wall_millis=a.PREP_END*1000-ctl.now())
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card)
        exclusive_bytes(root/'approved-clock-amendment.md',amendment)
        exclusive_json(root/'complete-retained-accounting.json',accounting)
        exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'planning-posted.json',dict(upper=a.plan()['actions']['planning'],
            basis='FULL_NEW_SOURCE_PREPARATION_UPPER_NO_REFUND',first_epoch=a.REPAIR_FIRST))
        exclusive_json(root/'host-names-preflight.json',names);common.bootstrap_contract(root)
        exclusive_json(root/'pre-qualification-calendar.json',packed)
        exclusive_json(root/'activation-intent.json',dict(retained=ancestors,host=host,health=health,
            shared=shared,provider_requests=0,first_preparation_epoch=a.PREPARATION_FIRST))
        result=a.install(db,source_commit=commit,source_sha256=common.sha(source),
            retained_sha256=common.sha(f.encoded(accounting)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',result)
        a.pending(db,now_ms=ctl.now())
        exclusive_json(root/'activation-result.json',dict(status='SAME_FIVE_HOLDS_ONE_PIN_SUCCESSOR',
            new_holds=0,provider_requests=0,full_posted_upper=a.plan()['full_upper_total'],
            first_preparation_epoch=a.PREPARATION_FIRST,old_costs_reset=False))
    signal.alarm(0);print(json.dumps(dict(status='SAME_FIVE_HOLDS_ONE_PIN_SUCCESSOR',root=str(root))))

if __name__=='__main__':
    if __import__('sys').argv[1:]==['begin']:begin()
    else:raise ValueError('F4BIND_EXACT_ACTION')
