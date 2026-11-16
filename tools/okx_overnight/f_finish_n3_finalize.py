"""Finish the SAME F2 publication: package already PASS, 3/4 user starts remain.

Never rerun package/data/hash/ACL, renew the clock or refund historical debits.
The old first Bobby receipt is authenticated/reused, NOT relabelled as new.
"""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import time
from collectors.okx.venue_bars import require
from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.snapshot_catalog import project_advance
from loaders.okx_venue import OHLCV_ID,CONTRACT
from storage_manifest import read_release_manifest,write_release_manifest
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f2q3_context as c
from tools.okx_overnight import f_finish_f2q3_control as original
from tools.okx_overnight import f_finish_f2q3_probe as probe
from tools.okx_overnight import f_finish_f2_package as package
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight.native_unit_receipt import parse
from tools.okx_overnight.authority import exclusive_json,host_admission
from tools.okx_overnight.dr1_release_package import committed_source
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.run_okx_nonbook_t1_20261112 import LEASES

WORK=c.PACKET/'finalize-1'
CONFIG=a.REPO/'configs/okx_n3_finalize_20261117.json'


def source():
    return pack(closure(a.REPO,['tools/okx_overnight/f_finish_n3_finalize.py',
        'tests/test_native_unit_receipt.py']))


def candidate():
    raw,pins=source()
    return dict(schema='HMD_N3_SAME_PUBLICATION_FINALIZATION_V1',authority_sha256=c.AUTHORITY,
        deadline_epoch=c.DEADLINE,source_zip_sha256=hashlib.sha256(raw).hexdigest(),source_sha256=pins,
        original_config_sha256=sha(c.CONFIG),prepared_sha256=sha(c.ROOT/'publication/prepared.json'),
        original_completion_sha256=sha(c.ROOT/'completion.json'),
        original_bobby_log_sha256=sha(c.ROOT/'publication'/(probe.NAME+'shadow-bobby.log')),
        component_reservation_sha256=sha(WORK/'component-reservation.json'),
        starts=dict(data=0,package=0,new_users=3,reused_users=1),old_budgets_reset=False)


def run():
    require(os.getuid()==1000 and Path.cwd().resolve()==a.REPO and
        os.environ.get('PRIMUS_HMD_N3_FINALIZE_APPROVED')=='approved','N3_FINAL_OWNER_APPROVAL')
    normal_slot();config=candidate()
    require(json.loads(a.read(CONFIG))==config and subprocess.check_output(
        ['git','show','HEAD:'+CONFIG.relative_to(a.REPO).as_posix()],cwd=a.REPO,timeout=20)==a.read(CONFIG),
        'N3_FINAL_EXACT_COMMITTED_CONFIGURATION')
    committed_source(a.REPO,*source());original.checked_config()
    c.authority(a.read(c.PACKET/'authority.json'),now=time.time())
    c.accounting(a.read(c.PACKET/'predecessor-accounting.json'),
        a.document(c.PACKET/'authority.json')['predecessor_accounting_sha256'])
    original.prior.immutable_predecessors();reg,result,actual=original.old_inputs()
    original.prior.clean_prior();a.host();host_admission(bulk=WORK,local=a.RUNTIME/'logs',headroom=False)
    require(int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024>=8*c.GIB,
        'N3_FINAL_ADMISSION_8G')
    old=a.document(c.ROOT/'completion.json');prepared=a.document(c.ROOT/'publication/prepared.json')
    require(old['failure']['error_type']=='JSONDecodeError' and old['consumer_released'] is False and
        old['published_manifest'] is False and prepared['status']=='F2Q3_NATIVE_PACKAGE_PASS_NOT_RELEASE' and
        prepared['source_zip_sha256']==json.loads(a.read(c.CONFIG))['source_zip_sha256'] and
        prepared['predecessor_result_sha256']==c.RESULT and prepared['post_acl']['parts']==3155 and
        prepared['post_acl']['rows']==12623268 and prepared['fixtures']['fixtures']['tests']==42 and
        all(prepared['fixtures']['fixtures'][key]==0 for key in ('failures','errors','skipped')),
        'N3_FINAL_GENUINE_PACKAGE_PASS_PRIOR_PARSE_FAILURE_ONLY')
    log=a.read(c.ROOT/'publication'/(probe.NAME+'package.log'))
    require(b'Finished with result: success' in log and
        b'Main processes terminated with: code=exited/status=0' in log,
        'N3_FINAL_ORIGINAL_NATIVE_PACKAGE_EXIT_ZERO')
    own=meter.own_cgroup()
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own.name,
        'CPUQuota=25%','MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],
        check=True,capture_output=True,timeout=20)
    require((own/'cpu.max').read_text().strip()=='25000 100000' and
        (own/'memory.max').read_text().strip()==str(256*c.MIB),'N3_FINAL_ACTUAL_CONTROLLER_CAPS')
    started=time.time();cpu=time.process_time();logical=0;last=-float('inf')
    expected=c.MANIFEST;published=False;failure=None;probes={}
    phase=Path('/sys/fs/cgroup'+probe.CGROUP)
    cpu0=int(dict(x.split() for x in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    oom0=int(dict(x.split() for x in (phase/'memory.events').read_text().splitlines())['oom_kill'])
    resource.setrlimit(resource.RLIMIT_CPU,(480,490))
    def stop(*_):raise TimeoutError('N3_FINAL_FIXED_CLOCK_STOP')
    for sig in (signal.SIGTERM,signal.SIGALRM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(min(900,c.DEADLINE-time.time()-120))))
    def guard(force=False):
        nonlocal last
        require(time.time()<min(started+900,c.DEADLINE-120) and
            time.process_time()-cpu<450 and logical<20*c.GIB,'N3_FINAL_INCLUSIVE_FINITE_BOUNDS')
        if not force and time.monotonic()-last<10:return
        last=time.monotonic()
        require(sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==expected,
            'N3_FINAL_NO_EXTERNAL_MANIFEST_REPIN')
        host_admission(bulk=WORK,local=a.RUNTIME/'logs',headroom=False)
        from collectors.okx.core30 import monitor_health
        require(monitor_health(a.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
            'N3_FINAL_MONITOR_HEALTH')
        used=int(dict(x.split() for x in (phase/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-cpu0
        require(0<=used<400 and int(dict(x.split() for x in (phase/'memory.events').read_text().splitlines())['oom_kill'])==oom0,
            'N3_FINAL_ALL_THREE_ACTUAL_USER_CPU_NO_OOM')
        require(meter.process_io()['rchar']+logical<20*c.GIB,'N3_FINAL_CONTROLLER_AND_USER_READ_CAP')
        atomic_json(WORK/'progress.json',dict(epoch=time.time(),cpu_seconds=time.process_time()-cpu,
            user_phase_cpu_seconds=used,read_bytes_charged=meter.process_io()['rchar']+logical,
            manifest_sha256=expected,published_manifest=published))
    def charge(kind,size):
        nonlocal logical
        require(kind=='read_bytes' and type(size) is int and size>=0,'N3_FINAL_METADATA_READ_ONLY')
        logical+=size;guard()
    try:
        with ExitStack() as stack:
            for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES,
                         a.RUNTIME/'state/locks/manifest__storage_release.lock'):
                handle=stack.enter_context(path.open('r+' if path.exists() else 'a+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(True)
            public=a.PHYSICAL/'storage'/package.PREFIX
            witness=c.ROOT/'publication/post-acl.jsonl'
            package.witnesses_unchanged(public,witness,prepared['post_acl'],guard=guard,charge=charge)
            proposed=a.document(c.ROOT/'publication/work/proposed-manifest.json')
            samples=[]
            with sqlite3.connect((public/'index.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as db:
                for sid, in db.execute('SELECT id FROM series ORDER BY id'):
                    samples.append(db.execute('SELECT path FROM parts WHERE series_id=? ORDER BY first_ms LIMIT 1',(sid,)).fetchone()[0])
            files=[str(probe.STORAGE/path) for path in (prepared['reader']['reference']['path'],
                package.PREFIX+'/release.json',package.PREFIX+'/index.sqlite',package.PREFIX+'/snapshots.jsonl',
                package.PREFIX+'/qualification.json','_primus_metadata/release_manifest.json',*samples)]
            directories=[str(probe.STORAGE),str(probe.STORAGE/'_primus_metadata'),str(probe.STORAGE/package.PREFIX)]
            probe_source=a.read(c.ROOT/'source/tools/okx_overnight/f_finish_f2q3_probe.py',65536)
            probe_pin=json.loads(a.read(c.CONFIG))['source_sha256']['tools/okx_overnight/f_finish_f2q3_probe.py']
            require(hashlib.sha256(probe_source).hexdigest()==probe_pin,'N3_FINAL_SAME_FROZEN_USER_PROBE')
            def params(mode,user):
                return dict(mode=mode,username=user,**reg['users'][user],deadline_epoch=c.DEADLINE,
                    artifact_reference=prepared['reader']['reference'],snapshot_reference=prepared['snapshot_reference'],
                    manifest_sha256=prepared['proposed_manifest_sha256'],canonical_manifest_sha256=expected,
                    shadow_root=str(probe.STORAGE/package.PREFIX/'_reader_shadow'),cases=prepared['cases'],
                    public_files=files,public_directories=directories)
            original_params=params('shadow','bobby')
            start=a.document(c.ROOT/'publication'/(probe.NAME+'shadow-bobby-start.json'))
            require(start['argv']==probe.native_argv(original_params,probe_source,
                source_sha256=probe_pin,now=start['started_epoch']),'N3_FINAL_ORIGINAL_BOBBY_EXACT_OWNED_ARGV')
            bobby_raw=a.read(c.ROOT/'publication'/(probe.NAME+'shadow-bobby.log'),2*c.MIB)
            report=original.probe_report(parse(bobby_raw,unit=probe.NAME+'shadow-bobby.service'),original_params)
            exclusive_json(WORK/'shadow-bobby-reused.json',dict(receipt=report,reexecuted=False,
                original_log_sha256=hashlib.sha256(bobby_raw).hexdigest(),original_start_sha256=
                sha(c.ROOT/'publication'/(probe.NAME+'shadow-bobby-start.json'))))
            probes['shadow-bobby']=report
            for mode,user in (('shadow','thanhvuong'),('post','bobby'),('post','thanhvuong')):
                guard(True);package.witnesses_unchanged(public,witness,prepared['post_acl'],guard=guard,charge=charge)
                if mode=='post' and not published:
                    previous=read_release_manifest(a.PHYSICAL/'storage')
                    desired=project_advance(previous,dataset_id=OHLCV_ID,contract=CONTRACT,
                        expected_current_sha256=reg['old_ohlcv_reference']['sha256'],
                        next_reference=prepared['snapshot_reference'],catalog_reference=prepared['catalogue_reference'],
                        catalog_evidence=prepared['catalogue_evidence'],stamp=proposed['updated_at'])
                    require(desired==proposed,'N3_FINAL_EXACT_ORIGINAL_SINGLE_DATASET_CAS')
                    guard(True);write_release_manifest(a.PHYSICAL/'storage',proposed)
                    expected=sha(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json');published=True
                    require(expected==prepared['proposed_manifest_sha256'],'N3_FINAL_EXPECTED_PUBLISHED_BYTES')
                    exclusive_json(WORK/'cas.json',dict(previous_sha256=c.MANIFEST,manifest_sha256=expected))
                require(original.prior.users()==reg['users'],'N3_FINAL_REAL_USERS_UNCHANGED')
                p=params(mode,user);name=probe.NAME+mode+'-'+user
                require(not (c.ROOT/'publication'/(name+'-start.json')).exists(),'N3_FINAL_UNUSED_USER_START_ONLY')
                logical+=4*c.GIB;guard(True)
                command=probe.native_argv(p,probe_source,source_sha256=probe_pin,now=time.time())
                exclusive_json(WORK/(name+'-start.json'),dict(argv=command,started_epoch=time.time()))
                with (WORK/(name+'.log')).open('xb') as out:
                    process=subprocess.Popen(command,stdout=out,stderr=subprocess.STDOUT)
                    try:
                        while process.poll() is None:
                            guard()
                            require((WORK/(name+'.log')).stat().st_size<=2*c.MIB,
                                'N3_FINAL_NATIVE_LOG_CAP')
                            time.sleep(1)
                        require(process.returncode==0,'N3_FINAL_ACTUAL_OWN_USER_UNIT_EXIT_ZERO')
                    finally:
                        if process.poll() is None:
                            subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],capture_output=True,timeout=20)
                            process.wait(timeout=15)
                value=original.probe_report(parse(a.read(WORK/(name+'.log'),2*c.MIB),unit=name+'.service'),p)
                exclusive_json(WORK/(mode+'-'+user+'-receipt.json'),value);probes[mode+'-'+user]=value
            guard(True)
            exclusive_json(WORK/'released.json',dict(status='N3_F2_ACTUAL_BOTH_USERS_RELEASE_PASS',
                manifest_sha256=expected,snapshot_reference=prepared['snapshot_reference'],probes=probes,
                source_proof_verified=True,consumer_released=True,published_reader=prepared['reader'],
                unchanged_package_source_zip_sha256=prepared['source_zip_sha256'],
                reused_original_bobby_receipt=True,new_package_starts=0,new_user_starts=3))
    except BaseException as exc:failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
    finally:
        signal.alarm(0)
        exclusive_json(WORK/'completion.json',dict(status='N3_F2_ACTUAL_BOTH_USERS_RELEASE_PASS' if failure is None
            else 'N3_FINAL_STOP_RETAINED',failure=failure,finished_epoch=time.time(),published_manifest=published,
            consumer_released=failure is None,manifest_sha256=expected,old_budgets_reset=False,
            reservation_settled=True,global_reservation_sha256=sha(c.PACKET/'reservation.json'),
            authority_sha256=c.AUTHORITY,new_package_starts=0,new_user_starts=len(probes)-('shadow-bobby' in probes),
            global_packet_debit=c.CAPS,actual_terminal_known=True,provider_gets=0,raw_deleted=0))
        exclusive_json(c.PACKET/'settlement.json',dict(status='PASS' if failure is None else 'FAILED',
            debit=c.CAPS,global_reservation_sha256=sha(c.PACKET/'reservation.json'),
            exactly_one_global_packet_debit=True,attempt_settlements_reference_same_global_reservation=True,
            all_historical_records_retained=True,old_budgets_reset=False,settled_epoch=time.time()))
    return 0 if failure is None else 1


def main():
    parser=argparse.ArgumentParser();parser.add_argument('mode',choices=('config','run'));args=parser.parse_args()
    if args.mode=='config':print(json.dumps(candidate(),indent=2,sort_keys=True));return 0
    return run()

if __name__=='__main__':raise SystemExit(main())
