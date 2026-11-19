"""One M4 pre-GET closeout and PREP activation; no native/market start."""
import ast
import io
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import time
import zipfile

from tools.okx_overnight import f4complete_m4_authority as a,f4r_activation as old,f4r_stop
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=old.activation.RUN/'f4complete-m4-20261119-v1'
PRIOR=old.activation.RUN/'f4complete-20261119-v1'
STAGE=old.activation.RUN/'f4-stage-2'


def now_ms():return int(time.time()*1000)


def proof():
    raw=old.read(STAGE/'canary/failure-final-cost.json')
    source=old.read(STAGE/'source.zip')
    finite.require(old.sha(raw)==a.OLD_FAILURE and old.sha(source)==a.OLD_SOURCE,
        'F4M4_EXACT_FAILED_HOST_SOURCE_AND_RECEIPT')
    failure=json.loads(raw)
    finite.require(failure['reason']=='F4_PRODUCTION_OLD_FULL_SIX_SCOPE_MANIFEST_JOIN'
        and failure['finite_token']==a.OLD_FINITE and failure['holds_retained'] is True,
        'F4M4_IDENTIFIED_PREGET_ORIGIN_FAILURE')
    folder=STAGE/'canary'
    finite.require({v.name for v in folder.iterdir()}=={'wire','failure-final-cost.json'}
        and not list((folder/'wire').iterdir()),'F4M4_NO_REGISTRATION_TRANSPORT_OR_START_INTENT')
    with zipfile.ZipFile(io.BytesIO(source)) as zipped:
        runtime=zipped.read('tools/okx_overnight/f4_production18_runtime.py')
        tree=ast.parse(runtime)
        register=next(v for v in tree.body if isinstance(v,ast.FunctionDef) and v.name=='register_cycle')
        initial=[v.lineno for v in ast.walk(register) if isinstance(v,ast.Call)
            and isinstance(v.func,ast.Attribute) and isinstance(v.func.value,ast.Name)
            and v.func.value.id=='bounds' and v.func.attr=='canonical_seen']
        freeze=[v.lineno for v in ast.walk(register) if isinstance(v,ast.Call)
            and isinstance(v.func,ast.Attribute) and isinstance(v.func.value,ast.Name)
            and v.func.value.id=='cycle' and v.func.attr=='freeze']
        finite.require(len(initial)==len(freeze)==1 and initial[0]<freeze[0],
            'F4M4_FROZEN_ORIGIN_FAILURE_BEFORE_NATIVE_INPUT_FREEZE')
    actual=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-okx-f4r-stage2-','--format','{{json .}}'],timeout=20)
    unit=subprocess.check_output(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4complete-stage2-canary-20261119.service',
        '-pMainPID','-pActiveState','-pNRestarts','-pExecMainStatus'],timeout=20)
    properties=dict(v.split('=',1) for v in unit.decode().splitlines())
    finite.require(not Path('/proc/2748592').exists() and not actual.strip() and properties==dict(MainPID='0',ActiveState='failed',
        NRestarts='0',ExecMainStatus='1'),'F4M4_ACTUAL_PROCESS_FREE_PREGET_STOP')
    return dict(schema='HMD_F4M4_EXACT_PREGET_ORIGIN_PROOF_V1',failure_sha256=old.sha(raw),
        old_source_sha256=old.sha(source),old_runtime_member_sha256=old.sha(runtime),
        unit=properties,actual_container_query_sha256=old.sha(actual),provider_requests=0,
        response_bytes=0,observed_ms=now_ms())


def screen(before):
    prior=json.loads(old.read(old.OLD_ROOT/'authority.json'))
    from tools.okx_overnight.f4_production18 import WHOLE_CAPS
    whole={k:prior['whole_amended_before'][k]+before['charged'][k]
        -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
    finite.require(all(whole[k]+a.NEW[k]<=WHOLE_CAPS[k] for k in WHOLE_CAPS)
        and all(before['charged'][k]+a.NEW[k]<=finite.CAPS[k] for k in finite.CAPS)
        and all(before['per_stage']['F4'][k]+a.NEW[k]<=cap for k,cap in zip(
            ('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)),
        'F4M4_FULL_NEW_ALLOWANCE_AND_ALL_PENDING_COSTS_FIT')
    from tools.okx_overnight import f4finish_fit
    prices=json.loads(old.read(PRIOR/'finish-qualified-prices.json'))
    result=f4finish_fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],
        prep=a.PREP,finalization=prices['finalization'],now_ms=now_ms(),authority=a)
    f4finish_fit.require_fit(result,authority=a)
    return dict(whole_before=whole,whole_caps=WHOLE_CAPS,new_caps=a.NEW,
        old_source_full_planning_fit=result,old_source_forecast_not_new_qualification=True,
        native_or_market_admission=False,all_old_full_holds_retained=True)


def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd()==old.activation.REPO
        and os.environ.get('PRIMUS_HMD_F4COMPLETE_M4_APPROVED')=='approved',
        'F4M4_EXPLICIT_BOBBY_OWNER_APPROVAL')
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce()
    finite.require(not ROOT.exists() and not (old.activation.RUN/'f4-stage-3').exists(),
        'F4M4_ONE_UNUSED_SUCCESSOR')
    raw=old.read(old.activation.REPO/a.DOC)
    finite.require(old.sha(raw)==a.PROPOSAL and raw==subprocess.check_output(
        ['git','show',a.CARD_COMMIT+':'+a.DOC]),'F4M4_COMMITTED_IMMUTABLE_APPROVED_CARD')
    for name in ('f4complete_m4_activation','f4complete_m4_authority','f4_host_profile','f_finish_budget'):
        path='tools/okx_overnight/'+name+'.py'
        finite.require(old.read(old.activation.REPO/path)==subprocess.check_output(['git','show','HEAD:'+path]),
            'F4M4_COMMITTED_SOURCE_BEFORE_LEDGER_WRITE')
    host=old.activation.host();proved=proof()
    current=old.read(old.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(old.sha(current)==a.MANIFEST,'F4M4_EXACT_READ_PIN_NO_REPIN')
    # A read-only metadata check authenticates the real original inventory
    # before any new reservation; it does not run the failed canary again.
    from tools.okx_overnight import f4_origin_bridge as bridge,f4_production18_bounds as bounds
    old_origin=bounds._canonical_seen_original(old.activation.PHYSICAL/'storage',old.r.OLD_MANIFEST,
        guard=lambda:None,charge=lambda *args:None)
    reg=json.loads(old.read(old.activation.RUN/'f4-stage-1/canary/registration.json'))
    finite.require(old.sha(finite.encoded(old_origin))==reg['canonical_origin_sha256']
        and len(old_origin['nodes'])==9752,'F4M4_EXACT_ORIGINAL_REGISTERED_INODES_BEFORE_RESERVATION')
    bridge_raw=old.read(PRIOR/'manifest-bridge.json',65536)
    with sqlite3.connect((old.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=a.BINDING,now_ms=now_ms())
        approved,_=old.r.authority(db)
        joined=bridge.checked_bridge(bridge_raw,expected_sha256=approved['manifest_bridge_sha256'],
            old_pin=old.r.OLD_MANIFEST,read_pin=a.MANIFEST)
        from tools.okx_overnight.f_finish_f4_ongoing import ELIGIBLE
        entries={v['dataset_id']:v for v in json.loads(current)['datasets'] if v['dataset_id'] in ELIGIBLE}
        finite.require(len(entries)==6 and old.sha(finite.encoded(entries))==joined['six_entries_sha256'],
            'F4M4_ALL_SIX_APPROVED_ENTRIES_IDENTICAL')
        finite.require(before['pending']==1 and before['stop_reason'] is None,'F4M4_EXACT_ONE_OLD_PENDING')
        screened=screen(before)
        row=f4r_stop.row_body(db,a.OLD_FINITE,shared=False)
        finite.require(row['state']=='PENDING' and row['gets']==row['response']==0
            and row['source_sha']==a.OLD_SOURCE and json.loads(row['reserved'])==a.OLD_BUDGET,
            'F4M4_EXACT_UNUSED_OLD_FINITE_ROW')
        # Do not begin a partial closeout if the standard same-day settlement
        # would need the separately specified elapsed-stop acknowledgement.
        state=daily.read_status(old.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now_ms())
        finite.require(state['pending_reservations']==1 and state['stop_reason'] is None,
            'F4M4_ORIGINAL_SHARED_NO_UNRELATED_STOP')
        with daily.DailyLedger(old.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now_ms()) as shared:
            work=f4r_stop.row_body(shared.db,a.OLD_SHARED,shared=True)
            finite.require(work['state']=='PENDING' and work['item']==a.OLD_SOURCE
                and now_ms()<=work['deadline_ms'] and now_ms()//daily.DAY==work['day'],
                'F4M4_CLOSE_BEFORE_LEASE_END_OR_IMPLEMENT_EXACT_ACK_FIRST')
            ROOT.mkdir(mode=0o700)
            exclusive_bytes(ROOT/'approved-card.md',raw);exclusive_bytes(ROOT/'read-manifest.json',current)
            exclusive_bytes(ROOT/'manifest-bridge.json',bridge_raw)
            exclusive_json(ROOT/'preget-proof.json',proved)
            exclusive_json(ROOT/'headroom-screen.json',screened)
            exclusive_json(ROOT/'closeout-intent.json',dict(finite_row=row,shared_row=work,
                source_commit=subprocess.check_output(['git','rev-parse','HEAD']).decode().strip(),
                host=host,profile=profile,owner_approval=a.OWNER,proposal_sha256=a.PROPOSAL))
            finite.settle(db,binding=a.BINDING,token=a.OLD_FINITE,
                actual=dict(a.OLD_BUDGET,requests=0,response_bytes=0),outcome='BLOCKED',fault=a.FAULT,now_ms=now_ms())
            shared.settle(a.OLD_SHARED,actual=json.loads(work['reserved']),growth_bytes=0,now_ms=now_ms())
            exclusive_json(ROOT/'old-shared-closeout.json',f4r_stop.row_body(shared.db,a.OLD_SHARED,shared=True))
        exclusive_json(ROOT/'old-finite-closeout.json',f4r_stop.row_body(db,a.OLD_FINITE,shared=False))
        result=a.install(db,proposal_raw=raw,source_sha256=old.sha(old.read(old.activation.REPO/
            'tools/okx_overnight/f4complete_m4_authority.py')),
            preget_proof_sha256=old.sha(old.read(ROOT/'preget-proof.json')),now_ms=now_ms())
        exclusive_json(ROOT/'authority.json',result)
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=result['authority']['source_sha256'],budget=a.PREP,
            now_ms=now_ms(),temp_peak_bytes=512*1024**2)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=now_ms()))
    print(json.dumps(dict(status='M4_FULL_PREGET_CLOSEOUT_AND_PREP_NOT_MARKET',root=str(ROOT),provider_requests=0)))


if __name__=='__main__':begin()
