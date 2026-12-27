"""One append-only replacement activation, no network or import-time writes."""
import json
import os
from pathlib import Path
import re
import resource
import signal
import time
from tools.okx_overnight import f4replacement as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4replacement_control.py'
FAILED='3697a78717b56f0678bb55619224cf0b6d7fcb995c2aae08f9bd3801e661c5d8'

def retained_accounting():
    from tools.okx_overnight.f4binding_control import retained_accounting as old_accounting
    facts=old_accounting();root=c.CONTROL/a.parent.ROOT_NAME
    exact={'authority.json':'d829a0bd223d6968251c40e169ce6287df1b9b5cf09cbdca030b839be5236f83',
        'STOP.json':'5c48e39907e6cf13139399593a82302d7665fc0807e1c8ac2b1dd8f941b1c384',
        'action-native_a-result.json':'b0fb7a86edd64ee78a834bfd7760681408ea126cfc200ffa5b5d0b1c1e0a0693',
        'native-116-2g/source.zip':'360d12eba8c2dfd872f60ea065cf1482927435eac244b5a8dee97ac93c97195e',
        'native-116-2g/config.json':'3e75ea04795017a3979eda7a0acfe3a994cb652b560b4471f6dfa611bee9358b',
        'native-116-2g/result.json':'b47ea605f36bc49ec7d37a1cef538c6134722777b9406d63c042d252a8bb0aa8'}
    for name,pin in exact.items():
        f.require(common.sha(common.read(root/name))==pin,'F4REPLACE_RETAIN_EXACT_NATIVE116_FAILURE')
    f.require(sorted(p.name for p in root.glob('action-*-intent.json'))==
        ['action-freeze_a-intent.json','action-native_a-intent.json']
        and not list(root.glob('native-117-*/native-start-intent.json'))
        and not list(root.glob('full-density-*/*/intent.json')) and not (root/'renewal').exists(),
        'F4REPLACE_NO_MATCHING_OR_NATIVE117_OR_GET')
    result=common.doc(root/'action-native_a-result.json')
    f.require(result['status']=='STOP_RETAINED'
        and result['charged_upper']==a.plan()['retained_posted']['failed_native116'],
        'F4REPLACE_FULL_FAILED_UPPER_NOT_MEASURED_REFUND')
    actual=json.loads(common.call(['sudo','-n','docker','inspect',FAILED]))[0]
    f.require(actual['Id']==FAILED and actual['State']['Status']=='exited'
        and actual['State']['Pid']==0 and actual['State']['ExitCode']==1
        and actual['State']['OOMKilled'] is False and actual['RestartCount']==0,
        'F4REPLACE_REAL_NATIVE116_TERMINAL')
    return dict(facts,failed_binding=exact,failed_container_id=FAILED,full_posted_plan=a.plan(),
        native117_forfeited=True,new_holds=0)

def actual_start_counts():
    """Authenticate stage9 lineage containers, not absolute native numbering.

    Stage9 authority starts with native84; prior stage8 remains retained in
    its own historical ceilings. Include failed containers and unstarted
    CREATEs. Unknown/running members stop admission rather than disappear.
    """
    raw=common.call(['sudo','-n','docker','ps','-a','--filter','name=primus-hmd',
        '--format','{{.ID}} {{.Names}}'])
    f.require(len(raw)<=65536,'F4REPLACE_BOUNDED_CONTAINER_REGISTRY')
    selected=[]
    for line in raw.decode().splitlines():
        short,name=line.split();match=re.fullmatch(r'primus-hmd-f4-production18-native-(\d+)-[12]g',name)
        family=('native' if match and int(match[1])>=84 else
            'matching' if name.startswith('primus-hmd-f4-full-f4-') and any(v in name for v in
                ('commissioning-completion','stage9-reschedule','prep-accounting-closeout',
                 'rewindow','bootstrap-night','calendar-window','single-successor','pre-native-binding','replacement-window','utc-transaction','utc-cache-correction','utc-cache-prefreeze')) else
            'create' if name in ('primus-hmd-okx-f4-commission-stage9-canary-gap-precreate',
                'primus-hmd-okx-f4-bootstrap-night-precreate','primus-hmd-okx-f4-window-corrected-precreate',
                'primus-hmd-okx-f4-replacement25-precreate','primus-hmd-okx-f4-utc25-precreate',
                'primus-hmd-okx-f4-utc-cache25-precreate','primus-hmd-okx-f4-cache-prefreeze25-precreate') else None)
        if family:selected.append((short,name,family))
    values=[]
    for short,name,family in selected:
        actual=json.loads(common.call(['sudo','-n','docker','inspect',short]))[0];state=actual['State']
        f.require(actual['Name']=='/'+name and state['Pid']==0 and actual['RestartCount']==0
            and state['Status'] in ('created','exited'),'F4REPLACE_ALL_RETAINED_LINEAGE_TERMINAL')
        started=state['StartedAt']!='0001-01-01T00:00:00Z'
        f.require(started if family!='create' else not started,'F4REPLACE_ACTUAL_START_VS_CREATE')
        values.append(dict(id=actual['Id'],name=name,family=family,started=started,
            exit_code=state['ExitCode'],oom=state['OOMKilled']))
    counts={k:sum(v['family']==k for v in values) for k in ('native','matching','create')}
    counts['containers']=len(values)
    f.require(counts['native']+2<=27 and counts['matching']+2<=22 and counts['create']+1<=10
        and counts['containers']+10<=62,'F4REPLACE_ALL_REMAINING_ACTUAL_STARTS_FIT')
    return dict(counts=counts,containers=values,remaining_planned=dict(native=2,matching=2,create=1,
        finite_market=2,natural_observations=3),caps=dict(native=27,matching=22,create=10,containers=62))

def metadata_handoff(storage,*,now_ms,source_sha256=None):
    from tools.okx_overnight import f4_daily_audit as audit, f4full_manifest as metadata
    started=time.monotonic();cpu=time.process_time()
    current=common.read(storage/'_primus_metadata/release_manifest.json',metadata.MAX_BYTES)
    f.require(common.sha(current)==a.MANIFEST,'F4REPLACE_EXACT_APPROVED_INITIAL_NEW_BYTES')
    previous=a.previous_bytes(current);source=common.read(audit.AUDIT_PATH,audit.AUDIT_CAP)
    report=audit.compare(previous,current,source,now_ms=now_ms)
    f.require(report['source_audit_sha256']==a.NEW_AUDIT,'F4REPLACE_INDEPENDENT_APPROVED_AUDIT')
    if source_sha256 is None:source_sha256=common.sha(common.read(Path(__file__).resolve()))
    receipt=metadata.checkpoint_receipt(report['diff'],source_sha256=source_sha256,binding=a.BINDING,
        verified_ms=now_ms,pending_work=0,work_started=False,previous_receipt_sha256=a.OLD_AUTHORITY)
    f.require(time.monotonic()-started<10 and time.process_time()-cpu<2
        and len(previous)+len(current)+len(source)+len(f.encoded(receipt))<=16*1024**2,
        'F4REPLACE_FIRST_METADATA_HANDOFF_BOUNDS')
    return previous,current,source,dict(receipt,audit=report,ordinal=1,
        preimage_reconstructed=True,old_preimage_found=False,max_handoffs=a.MAX_HANDOFFS)

def begin():
    from tools.okx_overnight import f4commission_control as ctl, f4full_measure,f4r_stop,n04_budget as daily
    from tools.okx_overnight.f4single_control import forecast,retained
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_REWINDOW_APPROVED')=='approved','F4REPLACE_EXACT_OWNER')
    now=time.time();a.clock(now)
    f.require(now<a.SOURCE_PREP_END and now+a.remaining(now)<a.PREP_END,
        'F4REPLACE_SOURCE_AND_WHOLE_REMAINING_FIXED_CLOCK')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4REPLACE_ONE_ROOT_UNUSED_STAGE9')
    card=common.read(repo/a.DOC);source=common.read(repo/MODULE)
    commit=common.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(common.sha(card)==a.PROPOSAL and common.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and common.call(['git','show',commit+':'+MODULE])==source,'F4REPLACE_COMMITTED_APPROVED_CARD_SOURCE')
    accounting=retained_accounting();ancestors=retained();counts=actual_start_counts()
    prices=common.doc(c.CONTROL/a.PREDECESSOR_ROOT/'pre-renewal-qualified-prices.json')
    names=f4full_measure.preflight_names();host=ctl.activation.host();health=a.health()
    with ctl.original_db() as db:
        a.parent.parent.hold_rows(db)
        shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
        f.require(shared['pending_reservations']==0 and shared['stop_reason'] is None
            and shared['historical_stop_acknowledged'],'F4REPLACE_CLEAN_CHECKPOINT_NOT_CALLER_WAIVER')
        previous,current,audit,metadata=metadata_handoff(ctl.activation.PHYSICAL/'storage',now_ms=ctl.now(),
            source_sha256=common.sha(source))
        packed=forecast(prices,shared,now_ms=ctl.now(),prep_wall_millis=a.PREP_END*1000-ctl.now())
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card)
        exclusive_json(root/'clock.json',dict(t0_epoch=a.ACTIVATION_FIRST,source_prep_end_epoch=a.SOURCE_PREP_END,
            prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,original_first_epoch=a.FIRST,
            original_preparation_first_epoch=a.PREPARATION_FIRST,clock_reset_allowed=False))
        exclusive_bytes(root/'previous-read-manifest.json',previous)
        exclusive_bytes(root/'read-manifest.json',current);exclusive_bytes(root/'source-audit.json',audit)
        exclusive_json(root/'metadata-handoff-1.json',metadata)
        exclusive_json(root/'actual-start-counts.json',counts)
        exclusive_json(root/'complete-retained-accounting.json',accounting)
        exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'planning-posted.json',dict(upper=a.plan()['actions']['replacement_source'],
            first_epoch=a.ACTIVATION_FIRST,basis='FULL_OLD_AND_NEW_NO_REFUND'))
        exclusive_json(root/'host-names-preflight.json',names);common.bootstrap_contract(root)
        exclusive_json(root/'pre-qualification-calendar.json',packed)
        exclusive_json(root/'activation-intent.json',dict(retained=ancestors,host=host,health=health,
            shared=shared,actual_counts=counts['counts'],provider_requests=0))
        result=a.install(db,source_commit=commit,source_sha256=common.sha(source),
            retained_sha256=common.sha(f.encoded(accounting)),metadata_sha256=common.sha(f.encoded(metadata)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',result);a.pending(db,now_ms=ctl.now())
        exclusive_json(root/'activation-result.json',dict(status='REPLACEMENT_SAME_FIVE_HOLDS_NO_MARKET',
            source_commit=commit,new_holds=0,provider_requests=0,old_costs_reset=False))
    signal.alarm(0);print(json.dumps(dict(status='REPLACEMENT_SAME_FIVE_HOLDS_NO_MARKET',root=str(root))))

if __name__=='__main__':
    if __import__('sys').argv[1:]==['begin']:begin()
    else:raise ValueError('F4REPLACE_EXACT_ACTION')
