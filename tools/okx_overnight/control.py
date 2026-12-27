"""Explicit packet-N activation and frozen N01 launch; --check writes nothing."""
import argparse
from contextlib import ExitStack
import hashlib
import io
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import sys
import time
import zipfile

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_a1_gate import R4_ID
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import authority as a
from tools.okx_overnight import n01
from tools.resume_okx_nonbook_t1_r4_20261112 import SOURCES as OLD_SOURCES, TESTS as OLD_TESTS, VERIFIED as OLD_VERIFIED, locked
from tools.run_okx_nonbook_t1_20261112 import OUTPUT,S1,IMAGE,IDENTITY,LEASES,POLICY,MANIFEST

NAME='primus-hmd-okx-n-20261113-n01-a1'
SOURCES=list(dict.fromkeys([*OLD_SOURCES,'collectors/okx/nonbook_a1_gate.py',
    'tools/okx_overnight/__init__.py','tools/okx_overnight/authority.py',
    'tools/okx_overnight/n01.py','tools/okx_overnight/control.py','tools/okx_overnight/n01_worker.py',
    'tools/okx_overnight/test_unit.py']))
TESTS=[*OLD_TESTS,'tests.test_okx_overnight_authority','tests.test_okx_overnight_encoder',
    'tests.test_okx_overnight_control']
VERIFIED=list(dict.fromkeys([*OLD_VERIFIED,*SOURCES]))
OLD_MANIFEST=a.RUNTIME/'state/okx_historical/phase_reference_release/20261112-QR-v1-r1/shadow/_primus_metadata/release_manifest.json'
CURRENT_MANIFEST=a.RUNTIME/'storage/_primus_metadata/release_manifest.json'
AUDIT=a.RUNTIME/'state/audits/binance_daily_matrix_phase_e.json'


def pins(names):return {name:sha(a.REPO/name) for name in names}


def bootstrap(digest):
    require(len(digest)==64 and all(c in '0123456789abcdef' for c in digest),'N01_ZIP_SHA')
    code=("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        "p=Path('/n/n01-a1-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={digest!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/okx_overnight/n01_worker.py',run_name='__main__')")
    return ['-I','-B','-c',code]


def safe_observation(document):
    # Do not retain Env, labels, secrets or unrelated Docker metadata.
    return {**{k:document[k] for k in ('Id','Image','RestartCount','State')},
        'HostConfig':{k:document['HostConfig'][k] for k in ('RestartPolicy','NanoCpus','Memory',
            'MemorySwap','PidsLimit','ReadonlyRootfs','CapDrop','SecurityOpt')},
        'Config':{k:document['Config'][k] for k in ('User','Entrypoint','Cmd')}}


def check():
    require(time.time()<a.ACTIVATED+28800-60,'N01_CLOCK_EXPIRED')
    require(sha(a.REPO/a.PACKET)==a.PACKET_SHA,'N_APPROVED_CARD_BYTES')
    old=json.loads((OUTPUT/'registration.json').read_bytes())
    require(sha(OUTPUT/'registration.json')==n01.PINS['registration.json'],'N_ORIGINAL_REGISTRATION')
    require(sha('/etc/primus-hmd-volume/policy.json')==POLICY==old['policy_sha256']
        and sha(IDENTITY)==old['identity_sha256'] and OUTPUT.stat().st_dev==old['output_device']
        and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==old['clock_domain'],'N_HOST_IDENTITY')
    health=monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json',time.time())
    require(health['healthy'],'N_FRESH_MONITOR')
    host=a.host_admission(bulk=OUTPUT,local=a.RUNTIME/'logs')
    mount=json.loads(subprocess.check_output(['sudo','-n','python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],text=True,timeout=20))
    require(mount['status']=='ACTIVE_BINDINGS_VERIFIED','N_ACTIVE_VOLUME')
    prior=OLD_MANIFEST.read_bytes();current=CURRENT_MANIFEST.read_bytes();audit=AUDIT.read_bytes()
    require(hashlib.sha256(prior).hexdigest()==MANIFEST,'N_BASELINE_MANIFEST')
    projection=a.manifest_projection(json.loads(prior),json.loads(current))
    require(hashlib.sha256(audit).hexdigest()==projection['current_audit_sha256']
        and json.loads(audit)['status']=='pass','N_EXTERNAL_AUDIT_PROOF')
    docker=safe_observation(json.loads(subprocess.check_output(['sudo','-n','docker','inspect',R4_ID],
        text=True,timeout=20))[0])
    with ExitStack() as stack:
        locked(stack);review=n01.review_r4(OUTPUT,docker,guard=lambda:None)
    require(sha(S1/'result.json')==n01.PINS['s1/result.json'],'N_S1_PIN')
    return dict(original_registration_sha256=n01.PINS['registration.json'],terminal_review=review,
        r4_observation_document=docker,s1_result_sha256=n01.PINS['s1/result.json'],
        manifest_sha256=hashlib.sha256(current).hexdigest(),baseline_manifest_sha256=MANIFEST,
        manifest_projection=projection,policy_sha256=POLICY,identity_sha256=old['identity_sha256'],
        clock_domain=old['clock_domain'],output_device=old['output_device'],image=IMAGE), \
        dict(host=host,health=health,mount=mount), (prior,current,audit)


def activate(inputs,facts,raw):
    require(not a.RUN.exists(),'N_EXCLUSIVE_ACTIVATION_ALREADY_EXISTS')
    a.RUN.mkdir(parents=True,mode=0o750)
    for name,value in zip(('baseline-manifest.json','read-manifest.json','binance-audit.json'),raw):
        a.exclusive_bytes(a.RUN/name,value)
    a.exclusive_bytes(a.RUN/'approved-packet.md',(a.REPO/a.PACKET).read_bytes())
    doc=a.activation_document(inputs=inputs,now=time.time())
    a.exclusive_json(a.RUN/'activation.json',doc);a.exclusive_json(a.RUN/'admission.json',facts)
    for phase,caps in a.CAPS.items():
        a.exclusive_json(a.RUN/(phase.lower()+'-ledger.json'),dict(phase=phase,
            status='AWAITING_REGRESSION' if phase=='N01' else 'WAITING_PREDECESSOR_PASS',
            phase_started_epoch=a.ACTIVATED if phase=='N01' else None,caps=caps,
            worker_starts=0,cpu_seconds_charged=16480 if phase=='N01' else 0,
            requests_charged=177 if phase=='N01' else 0,response_bytes_charged=375836283 if phase=='N01' else 0,
            raw_deleted=0))
    return doc


def regression(*,exception=False):
    require(not (a.RUN/'n01-a1-registration.json').exists(),'N_NO_HEAVY_TEST_WITH_ACTIVE_CAPTURE')
    before=pins(VERIFIED);test_pins=pins([n.replace('.','/')+'.py' for n in TESTS])
    command=['/usr/local/bin/primus-build','--wait','--',
        '/home/bobby/pool_alpha/.venv/bin/python','-B','-m','unittest',*TESTS]
    prior=resource.getrusage(resource.RUSAGE_CHILDREN);started=time.monotonic()
    if exception:
        from tools.okx_overnight.test_unit import run_exception
        result,isolated=run_exception(before,test_pins,TESTS)
        command=result.args
    else:result=subprocess.run(command,capture_output=True,text=True,timeout=900)
    after=resource.getrusage(resource.RUSAGE_CHILDREN)
    receipt=dict(command=command,returncode=result.returncode,stdout=result.stdout,stderr=result.stderr,
        wall_seconds=time.monotonic()-started,
        cpu_seconds=(isolated['cpu_seconds_charged'] if exception else
            after.ru_utime+after.ru_stime-prior.ru_utime-prior.ru_stime),
        source_sha256=before,test_sha256=test_pins,exception_used=exception)
    if exception:receipt['isolation_evidence']=isolated
    require(len(encoded(receipt))<=16*1024**2,'N_TEST_OUTPUT_CAP')
    number=1+len(list(a.RUN.glob('n01-regression-*.json')))
    receipt['evidence_name']=f'n01-regression-{number}.json'
    a.exclusive_json(a.RUN/receipt['evidence_name'],receipt)
    print(result.stderr[-12000:],file=sys.stderr,flush=True)
    require(result.returncode==0 and 'skipped=' not in result.stderr,'N_FULL_REGRESSION_PASS_ZERO_SKIPS')
    require(before==pins(VERIFIED) and test_pins==pins(test_pins),'N_MATCHING_TESTED_SOURCE')
    return receipt


def frozen_source(verified):
    data=io.BytesIO();expanded=0
    with zipfile.ZipFile(data,'w',zipfile.ZIP_DEFLATED) as archive:
        for name in SOURCES:
            path=a.REPO/name
            require(path.resolve()==path and path.stat().st_size<=1024**2,'N_SOURCE_SAFE_PATH')
            raw=path.read_bytes();expanded+=len(raw)
            require(hashlib.sha256(raw).hexdigest()==verified[name],'N_SOURCE_PIN')
            archive.writestr(name,raw)
    require(expanded<=4*1024**2 and data.tell()<=4*1024**2,'N_SOURCE_CAP')
    return data.getvalue()


def argv(digest):
    result=['sudo','-n','docker','run','-d','--pull','never','--name',NAME,'--restart','no','--read-only',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory','2g',
        '--memory-swap','2g','--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=1m','--log-opt','max-file=2','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1']
    for src,dst,ro in ((a.RUN,'/n',False),(OUTPUT,'/output',False),(S1,'/s1',True),
        (a.RUNTIME/'storage/_primus_metadata','/canonical',True),
        (a.RUNTIME/'state/monitoring','/monitor',True),(a.RUNTIME/'logs','/local-check',True),
        (a.RUNTIME/'state/locks','/locks',False),(IDENTITY,'/identity.json',True),
        (Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',True),
        *[(path,f'/lease-{i}.lock',False) for i,path in enumerate(LEASES)]):
        result+=['--mount',f'type=bind,src={src},dst={dst}'+(',readonly' if ro else '')]
    return result+['--entrypoint','python',IMAGE,*bootstrap(digest)]


def launch():
    require(not (a.RUN/'n01-a1-registration.json').exists(),'N01_ONE_USE_A1')
    activation=json.loads((a.RUN/'activation.json').read_bytes());a.validate_activation(activation,now=time.time())
    receipts=[json.loads(path.read_bytes()) for path in sorted(a.RUN.glob('n01-regression-*.json'))]
    tested=receipts[-1] if receipts else regression()
    require(tested['returncode']==0 and 'skipped=' not in tested['stderr']
        and tested['source_sha256']==pins(VERIFIED)
        and tested['test_sha256']==pins([n.replace('.','/')+'.py' for n in TESTS]),'N01_FRESH_MATCHING_REGRESSION')
    receipts=[json.loads(path.read_bytes()) for path in a.RUN.glob('n01-regression-*.json')]
    inputs,_,_=check();require(inputs==activation['inputs'],'N_ACTIVATION_INPUT_DRIFT')
    subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],check=True,stdout=subprocess.DEVNULL,timeout=20)
    with ExitStack() as stack:
        locked(stack)
        require(tested['source_sha256']==pins(VERIFIED),'N01_FROZEN_TESTED_SOURCE')
        raw=frozen_source(tested['source_sha256']);digest=hashlib.sha256(raw).hexdigest()
        # Conservative120s debit for unmetered lightweight preparation before
        # durable activation, plus measured matching tests and60s launch reserve.
        overhead=120+math.ceil(sum(r['cpu_seconds'] for r in receipts))+60
        amended=n01.amendment(activation_sha256=sha(a.RUN/'activation.json'),
            review=inputs['terminal_review'],overhead_cpu_seconds=overhead)
        command=argv(digest)
        reg=dict(status='OWNER_APPROVED_N01_A1_FROZEN',activation_sha256=sha(a.RUN/'activation.json'),
            source_sha256={name:tested['source_sha256'][name] for name in SOURCES},source_zip_sha256=digest,
            deadline_amendment=amended,deadline_amendment_sha256=hashlib.sha256(encoded(amended)).hexdigest(),
            manifest_sha256=inputs['manifest_sha256'],registered_epoch=time.time(),
            head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            dirty_source=subprocess.run(['git','diff','--quiet','HEAD','--',*VERIFIED]).returncode!=0,
            regression_sha256=sha(a.RUN/tested['evidence_name']),argv=command,
            regression_evidence=[dict(path=r['evidence_name'],sha256=sha(a.RUN/r['evidence_name'])) for r in receipts],
            preparation_conservative_cpu_seconds=120,launch_conservative_cpu_seconds=60,
            raw_deleted=0,old_budgets_reset=False)
        a.exclusive_bytes(a.RUN/'n01-a1-source.zip',raw)
        a.exclusive_json(a.RUN/'n01-a1-amendment.json',amended)
        a.exclusive_json(a.RUN/'n01-a1-registration.json',reg)
    cid=subprocess.check_output(command,text=True,timeout=45).strip()
    a.exclusive_json(a.RUN/'n01-a1-launch.json',dict(container_id=cid,name=NAME,launched_epoch=time.time()))
    print(json.dumps(dict(status='N01_A1_STARTED_NOT_YET_COMPLETE',container_id=cid,
        reused_files=168,prior_cpu_seconds_charged=amended['prior_cpu_seconds_charged'],
        deadline_epoch=amended['deadline_epoch'],runtime=str(a.RUN))),flush=True)


def main():
    os.umask(0o027)
    modes=argparse.ArgumentParser(description=__doc__)
    group=modes.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true');group.add_argument('--activate-approved',action='store_true')
    group.add_argument('--test-approved',action='store_true')
    group.add_argument('--test-exception-approved',action='store_true')
    group.add_argument('--run-n01-approved',action='store_true');args=modes.parse_args()
    require(os.getuid()==1000 and Path.cwd().resolve()==a.REPO,'N_BOBBY_EXACT_REPO')
    require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion','N_BRANCH')
    if args.check:
        inputs,facts,_=check();print(json.dumps(dict(status='N_READ_ONLY_PREFLIGHT_PASS',
            inputs=inputs,host=facts['host'],runtime_writes=0)));return
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved','N_EXPLICIT_OWNER_APPROVAL')
    if args.test_approved or args.test_exception_approved:
        a.validate_activation(json.loads((a.RUN/'activation.json').read_bytes()),now=time.time())
        regression(exception=args.test_exception_approved);return
    if args.activate_approved:
        inputs,facts,raw=check();doc=activate(inputs,facts,raw)
        print(json.dumps(dict(status=doc['status'],activation_epoch=a.ACTIVATED,deadline_epoch=a.DEADLINE,
            activation_sha256=sha(a.RUN/'activation.json'))));return
    launch()


if __name__=='__main__':main()
