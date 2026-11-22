"""One PIN-JOIN PREP activation, retaining every original row and artifact."""
import hashlib
import json
import os
import resource
import signal
import subprocess
from tools.okx_overnight import f4pinjoin_authority as a,f4commission_control as ctl
from tools.okx_overnight import f4r_context as c,f4r_stop,n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json


def retained():
    root=c.CONTROL/a.OLD_ROOT_NAME
    f=a.finite;receipts={}
    f.require(ctl.sha(ctl.read(root/'failed-preparation-closeout.json'))==a.CLOSEOUT,
        'F4PINJOIN_ORIGINAL_FAILED_CLOSEOUT_UNCHANGED')
    groups=[(p.parent,'native') for p in root.glob('native-*-*g/native-start-intent.json')]
    groups += [(p.parent,'matching') for p in root.glob('full-density-*/*/intent.json')]
    groups += [(root/'precreate','create')]
    f.require([sum(kind==label for _,kind in groups) for label in ('native','matching','create')]==[4,3,1],
        'F4PINJOIN_EXACT_USED_FOUR_NATIVE_THREE_MATCHING_ONE_CREATE')
    for folder,kind in groups:
        names=(('config.json','result.json','inspect.json','launch.json') if kind=='native' else
            ('intent.json','terminal.json','inspect.json','created.json') if kind=='matching' else
            ('intent.json','terminal.json','inspect.json','create.json'))
        for name in names:
            path=folder/name;receipts[str(path.relative_to(root))]=ctl.sha(ctl.read(path,1024**2))
    return receipts


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4now_day
    from tools.okx_overnight.f4complete_preflight import calendar_fit
    from tools.okx_overnight.a1_meter import allocation
    from tools.okx_overnight.f4full_measure import preflight_names
    enforce(memory_bytes=1024**3);resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    f=a.finite;repo=ctl.activation.REPO;root=c.context()['root']
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_PIN_JOIN_APPROVED')=='approved'
        and not root.exists() and not c.context()['stage'].exists(),
        'F4PINJOIN_EXACT_APPROVED_UNUSED_SUCCESSOR_ONLY')
    f.require(ctl.now()+a.remaining(ctl.now())*1000<a.PREP_END*1000,
        'F4PINJOIN_ALL_REMAINING_PREP_CLOCK_NOT_RENEWED')
    card=ctl.read(repo/a.DOC);name='tools/okx_overnight/f4pinjoin_control.py';source=ctl.read(repo/name)
    f.require(ctl.sha(card)==a.PROPOSAL
        and subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC],timeout=15)==card
        and subprocess.check_output(['git','show','HEAD:'+name],timeout=15)==source,
        'F4PINJOIN_CARD_AND_ACTIVATION_SOURCE_COMMITTED')
    evidence=retained();old=c.CONTROL/a.OLD_ROOT_NAME
    for name in evidence:
        if name.endswith('/inspect.json'):
            previous=ctl.doc(old/name);cid=previous['Id']
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
            f.require(actual['Id']==cid and not actual['State']['Running'] and actual['State']['Pid']==0
                and not actual['State']['OOMKilled'] and actual['RestartCount']==0
                and actual['State']['Status']==previous['State']['Status']
                and actual['State']['ExitCode']==previous['State']['ExitCode'],
                'F4PINJOIN_ACTUAL_PREDECESSORS_TERMINAL_NO_RETRY')
    names=preflight_names();health=a.health();host=ctl.activation.host()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=f.status(db,binding=a.BINDING,now_ms=ctl.now());used=ctl.whole(before)
        ctl.check_headrooms(before,used)
        state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None
            and state['historical_stop_acknowledged'],'F4PINJOIN_KEEP_SHARED_STOP_ACK_ZERO_PENDING')
        from tools.okx_overnight.f4commission_network import retained_links
        retained_links(list(shared.db.execute('SELECT * FROM f4_finite_links ORDER BY token')),require_renewal=False)
        raw=ctl.read(c.CONTROL/a.parent.parent.ROOT_NAME/'remaining-pipeline-price.json')
        f.require(ctl.sha(raw)==a.parent.PRICE,'F4PINJOIN_RETAINED_PRICE_FORECAST_NOT_QUALIFICATION')
        prices=json.loads(raw);prices['prep_debit']=dict(a.PREP)
        renewal=daily.costs(cpu_millis=100000,read_bytes=64*1024**2,output_bytes=32*1024**2,
            requests=20,response_bytes=16*1024**2,wall_millis=300000)
        forecast=calendar_fit(prices,now_ms=ctl.now(),charged={k:state['charged'][k]+renewal[k]
            for k in daily.CAPS},prep_wall_millis=max(0,a.PREP_END*1000-ctl.now()),policy=a)
        # Retained old evidence consumes the original 2GiB PREP output. Only
        # genuinely new work consumes the new2GiB; both remain inside14GiB.
        f.require(allocation(old)['allocated_bytes']<=a.OLD_ACTUAL['output_bytes'],
            'F4PINJOIN_RETAIN_OLD_OUTPUT_INSIDE_ORIGINAL_DEBIT')
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card)
        exclusive_json(root/'host-names-preflight.json',names)
        exclusive_json(root/'activation-intent.json',dict(financial_before=before,whole_before=used,
            shared_before=state,retained=evidence,health=health,host=host,forecast=forecast,
            planning_actual='UNKNOWN_NOT_ZERO_INCLUDED_IN_FULL2500CPU48GiB2GiB_PREP',
            original_first_epoch=a.FIRST,provider_requests=0))
        receipt=a.install(db,proposal_raw=card,source_sha256=ctl.sha(source),
            retained_sha256=hashlib.sha256(f.encoded(evidence)).hexdigest(),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=ctl.sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=4*f.GIB)
        f4now_day.install(shared.db,receipt)
        exclusive_json(root/'activation-result.json',dict(status='PIN_JOIN_SUCCESSOR_PREP_RESERVED_NO_MARKET',
            financial=f.status(db,binding=a.BINDING,now_ms=ctl.now()),shared=shared.report(now_ms=ctl.now()),
            old_prep_failed_retained=True,old_costs_reset=False))
    signal.alarm(0)
    print(json.dumps(dict(status='PIN_JOIN_SUCCESSOR_PREP_RESERVED_NO_MARKET',root=str(root))))


if __name__=='__main__':begin()
