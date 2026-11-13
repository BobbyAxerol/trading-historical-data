"""WITHDRAWN native N204 runner; retained data checks are not commissioning.

The shared ledger/wire/journal are reused. Only frozen core5 native series
are fetched; accepted snapshots, private pilot cursors and environments stay
unchanged. Archive/non-book commissioning remains separately gated.

Completion audit found that the native build scope does NOT implement N2's
required pinned-image/read-only-root/container-security profile. Neither
entry point may run again. Keep frozen sources/receipts and captured payloads;
a future properly isolated runner needs new authority, not a third N2 start.
"""
from contextlib import ExitStack
from dataclasses import asdict
import fcntl
import gc
import hashlib
import io
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import tarfile
import threading
import time
import unittest
from unittest.mock import patch

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.venue_bars import Instrument, RATIO_FIELDS
from collectors.okx.venue_journal import Request, encoded
from collectors.okx.venue_native_rest import CORE5, MinuteRequest, NativeMinuteJournal
from collectors.okx.venue_journal import VenueJournal
from loaders.okx_venue import CryptoOKX1m, OKXFuturesMetrics5m
from tools.okx_overnight import night_n2 as n, a1_meter as meter
from tools.okx_overnight.authority import exclusive_json, host_admission
from tools.okx_overnight.authority import exclusive_bytes
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight.n04_budget import DailyLedger, CAPS, GROWTH_CAP, costs
from tools.okx_overnight.n04_wire import JsonWire, digest
from tools.okx_overnight.night_n2_observe import ACTIVATION_SHA

STARTED = 1794596716  # First N204 preparation, not a renewable worker clock.
DEADLINE = min(STARTED + 2700, n.DEADLINE)
ROOT = n.RUN/'incremental'
OUT = ROOT/'canary-r2'
PHYSICAL = Path('/mnt/primus_market_data_01/primus/historical-market-data')
MANIFEST_SHA = 'c90db937643c344d084f6cff6f48ab7e0fa1233072f3238385268e3b34727b89'
N203_SHA = '9de6f01e081503678b2c6696804723f3f141ae0c5fef102ad7189cbbc909af1d'
POLICY_SHA = '40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
IDENTITY_SHA = '66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc'
KINDS = ('minute', 'open_interest', *RATIO_FIELDS)
TESTS = ('tests.test_okx_n2_incremental', 'tests.test_okx_overnight_n04_budget',
    'tests.test_okx_overnight_n04_wire', 'tests.test_okx_overnight_n04_plan',
    'tests.test_okx_overnight_n04_cycle', 'tests.test_okx_overnight_n04_liquidity',
    'tests.test_okx_venue_native_rest', 'tests.test_okx_venue_journal')


def require_execution_profile():
    """No environment switch or silent native fallback can qualify this code."""
    raise n.N2Error('N204_NATIVE_RUNNER_WITHDRAWN_EXECUTION_PROFILE_NOT_QUALIFIED')


def policy_sha():
    # One N2 policy for all THREE future services, not a private venue quota.
    return digest(dict(schema='N2_SHARED_INCREMENTAL_V1', approval=n.PROPOSAL_SHA,
        caps=CAPS, growth_cap=GROWTH_CAP, spacing_ms=1010,
        timers=['primus-hmd-okx-n2-'+s for s in ('eth-rest','eth-archive','venue')],
        core5=list(CORE5), scope='N204_FROZEN_ACCEPTED_IDS_NO_NEW_BOOK_SYMBOL_OR_DATED_CONTRACT'))


def window(last_ms, *, step, count, now_ms):
    """Oldest uncertified boundary, five-minute overlap, closed-grid lag."""
    n.require(type(last_ms) is int and type(now_ms) is int and step in (60000,300000)
        and type(count) is int and 1 <= count <= (300 if step==60000 else 100),
        'N204_EXACT_CERTIFIED_FRONTIER_AND_PAGE_CAP')
    n.require(last_ms % step == 0, 'N204_CERTIFIED_GRID')
    start = last_ms + step - 300000
    end = min(start+step*count, (now_ms-120000)//step*step)
    n.require(start >= 0 and end > start and end > last_ms,
        'N204_NO_ELIGIBLE_CLOSED_WINDOW_OR_BACKLOG_JUMP')
    return start, end


def request(kind, symbol, start, end):
    n.require(kind in KINDS and symbol in {s+'-USDT-SWAP' for s in CORE5},
        'N204_FROZEN_CORE5_NATIVE_ONLY')
    inst=asdict(Instrument(symbol,'SWAP',symbol.split('-')[0],'USDT'))
    return (MinuteRequest(kind,inst,start,end) if kind=='minute' else
        Request(kind,inst,start,end-1))  # Rubik end is inclusive; window is half-open.


class VenueWire(JsonWire):
    """Exact frozen canary requests, not a general route validator bypass."""
    def __init__(self, *, requests, **kwargs):
        self.allowed = frozenset(digest([r.path,r.params()]) for r in requests)
        n.require(self.allowed and len(self.allowed)<=25, 'N204_FINITE_CANARY_PLAN')
        for r in requests:
            checked=request(r.kind,r.instrument['inst_id'],r.start_ms,
                r.end_ms if r.kind=='minute' else r.end_ms+1)
            n.require(checked==r, 'N204_EXACT_NATIVE_REQUEST_PROFILE')
        super().__init__(**kwargs)

    def _validate(self,path,params):
        n.require(digest([path,params]) in self.allowed, 'N204_EXACT_FROZEN_CANARY_REQUEST')


def compare_overlap(kind, normalized, published):
    """Economic fields only; observations/hashes can legitimately be newer."""
    n.require(published, 'N204_REQUIRED_PUBLIC_OVERLAP_NOT_EMPTY')
    if kind=='minute':
        fields=('open','high','low','close','volume','quote_volume','volume_native',
            'volume_ccy','symbol','time','interval','volume_unit','volume_native_unit',
            'quote_volume_unit','market','contract_type','expiry_ms')
        changed=[key for key in fields if normalized.get(key)!=published.get(key)]
    elif kind=='open_interest':
        fields=('sum_open_interest','sum_open_interest_value','open_interest_contracts',
            'open_interest_unit','open_interest_value_unit')
        changed=[key for key in fields if normalized.get(key)!=published.get(key)]
    else:
        changed=[] if normalized['value']==published[RATIO_FIELDS[kind]] else [RATIO_FIELDS[kind]]
    n.require(not changed,'N204_SOURCE_REVISION_QUARANTINE:'+','.join(changed))


def main():
    """One finite Bobby process under the ordinary slot, never auto-retry."""
    require_execution_profile()
    os.umask(0o027); normal_slot()
    n.require(os.environ.get(n.APPROVAL_ENV)==n.OWNER_REPLY and os.getuid()==1000,
        'N204_APPROVED_BOBBY_ONLY')
    reg=json.loads((OUT/'registration.json').read_bytes())
    n.require(reg['started_epoch']==STARTED and reg['deadline_epoch']==DEADLINE
        and not (OUT/'started.json').exists(), 'N204_ONE_NATIVE_CANARY_START_NO_RESET')
    own=meter.own_cgroup(); unit=own.name
    n.require(unit.startswith('primus-build-') and unit.endswith('.scope'), 'N204_OWN_BUILD_SCOPE_ONLY')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',unit,
        'CPUQuota=100%','MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0','TasksMax=128'],check=True,timeout=15)
    expected={'cpu.max':'100000 100000','memory.max':str(2*n.GIB),'memory.swap.max':'0','pids.max':'128'}
    n.require(all((own/k).read_text().strip()==v for k,v in expected.items()),'N204_KERNEL_FINITE_ENVELOPE')
    exclusive_json(OUT/'started.json',dict(epoch=time.time(),source_sha256=reg['source_zip_sha256'],
        scope=unit,ordinal=2,worker_kind='FINITE_NATIVE_CANARY_NOT_DAEMON'))
    cpu0=int(dict(l.split() for l in (own/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    latest={}; last=-float('inf'); stop=threading.Event(); ledger=None; reservation=None
    def fixed():
        n.require(time.time()<DEADLINE-60, 'N204_ORIGINAL_PREPARATION_CLOCK')
        n.require(sha(n.RUN/'activation.json')==ACTIVATION_SHA
            and sha(n.RUN/'n203-v3/completion.json')==N203_SHA
            and sha(n.RUNTIME/'storage/_primus_metadata/release_manifest.json')==MANIFEST_SHA
            and sha('/etc/primus-hmd-volume/policy.json')==POLICY_SHA
            and sha(PHYSICAL/'.volume-identity.json')==IDENTITY_SHA
            and sha(OUT/'source.zip')==reg['source_zip_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==n.BOOT,
            'N204_APPROVAL_SOURCE_BOOT_RELEASE_VOLUME_PINS')
        n.require(PHYSICAL.stat().st_dev==2048 and PHYSICAL.stat().st_dev==OUT.resolve().stat().st_dev,
            'N204_PHYSICAL_VOLUME_NOT_ROOT_FALLBACK')
        host_admission(bulk=OUT,local=n.RUNTIME/'logs',headroom=False)
        n.require(monitor_health(n.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
            'N204_MONITOR_HARD_STOP')
    def guard(response_reserve=0):
        nonlocal latest,last
        fixed_time=time.time(); n.require(fixed_time<DEADLINE-60,'N204_FINITE_DEADLINE')
        if ledger is not None and response_reserve:
            report=ledger.report(now_ms=int(fixed_time*1000))
            n.require(report['charged']['requests']+1<=1200
                and report['charged']['response_bytes']+response_reserve<=128*n.MIB,
                'N204_FINITE_NETWORK_CAP_IN_ADDITION_TO_DAILY')
        if time.monotonic()-last<1:return
        fixed(); observed=meter.process_measurement(); allocation=meter.allocation(ROOT.resolve())
        cpu=reg['prep_cpu_debit']+max(observed['process_tree_cpu_seconds'],
            int(dict(l.split() for l in (own/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6-cpu0)
        reads=reg['prep_read_debit']+observed['process_io']['rchar']
        n.require(cpu<1740 and reads<16*n.GIB-8*n.MIB
            and allocation['output_bytes']+reg['prep_output_debit']<n.GIB-8*n.MIB
            and allocation['temp_bytes']<=n.GIB,'N204_CUMULATIVE_PREP_TEST_CANARY_COST')
        n.require(int(dict(l.split() for l in (own/'memory.events').read_text().splitlines())['oom_kill'])==0,
            'N204_NO_OOM')
        latest=dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,**allocation,
            process_peak_rss_kib=observed['process_peak_rss_kib'],
            cgroup_memory_current_bytes=int((own/'memory.current').read_text()))
        last=time.monotonic()
    def abort(*_):raise TimeoutError('N204_FINITE_OR_WATCHDOG_STOP')
    for sig in (signal.SIGALRM,signal.SIGTERM,signal.SIGXCPU,signal.SIGUSR1):signal.signal(sig,abort)
    signal.alarm(max(1,int(DEADLINE-time.time()-60)));resource.setrlimit(resource.RLIMIT_CPU,(1620,1680))
    def watch():
        while not stop.wait(10):
            try:fixed()
            except Exception:os.kill(os.getpid(),signal.SIGUSR1);return
    try:
        fixed();host_admission(bulk=OUT,local=n.RUNTIME/'logs',headroom=True)
        n.validate_activation(json.loads((n.RUN/'activation.json').read_bytes()),now=time.time())
        with ExitStack() as stack:
            for lock in (n.RUNTIME/'state/locks/maintenance__single_heavy.lock',
                *[n.RUNTIME/'state/okx_historical'/p for p in ('phase_h03_numeric30/pilot.lock',
                'phase_h03_estimate/pilot.lock','phase_h09_raw30/batch.lock','phase_h02/metadata.lock')]):
                handle=stack.enter_context(lock.open('r+'));fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            threading.Thread(target=watch,daemon=True).start()
            # These are tiny fixtures with injected transport. Network calls
            # are denied during tests even though the later canary needs GET.
            with patch('socket.socket.connect',side_effect=AssertionError('OFFLINE_FIXTURE_NETWORK_DENIED')):
                result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(TESTS))
            exclusive_json(OUT/'tests.json',dict(tests=result.testsRun,failures=len(result.failures),
                errors=len(result.errors),skipped=len(result.skipped),fixture_network='DENIED'))
            n.require(result.wasSuccessful() and not result.skipped,'N204_FULL_MATCHING_FIXTURES_PASS')
            guard()
            clock=lambda:int(time.time()*1000)
            ledger=stack.enter_context(DailyLedger((ROOT/'shared-daily.sqlite').resolve(),
                binding=digest([n.PROPOSAL_SHA,ACTIVATION_SHA,'N204_SHARED']),now_ms=clock(),policy_digest=policy_sha()))
            reservation=ledger.reserve(kind='work',cycle=digest(['N204','venue-canary-v1']),
                item=digest(['N204','finite-commissioning']),limits=costs(cpu_millis=1800000,
                    wall_millis=2700000,read_bytes=16*n.GIB,output_bytes=n.GIB),now_ms=clock())
            plans=[]; readers={}; now=clock()
            for base in CORE5:
                symbol=base+'-USDT-SWAP'
                for kind in KINDS:
                    if kind not in readers:
                        readers[kind]=(CryptoOKX1m(storage_root=n.RUNTIME/'storage') if kind=='minute'
                            else OKXFuturesMetrics5m(storage_root=n.RUNTIME/'storage'))
                    reader=readers[kind]
                    coverage=reader.coverage(symbol);step=60000 if kind=='minute' else 300000
                    start,end=window(coverage['last_ms'],step=step,count=300 if kind=='minute' else 100,now_ms=now)
                    plans.append((request(kind,symbol,start,end),start,end,coverage))
            exclusive_json(OUT/'plan.json',dict(status='FROZEN_OLDEST_FIRST_PRIVATE_CANARY',
                requests=[dict(request=asdict(r),path=r.path,params=r.params(),start_ms=s,end_ms=e,
                    published_last_ms=c['last_ms']) for r,s,e,c in plans],
                published_manifest_sha256=MANIFEST_SHA,policy_sha256=policy_sha(),permanent_updater=False))
            wire=VenueWire(requests=[r for r,_,_,_ in plans],ledger=ledger,root=(OUT/'wire').resolve(),
                cycle=digest(['N204','venue-canary-v1']),clock_ms=clock,guard=guard,
                growth=lambda:meter.allocation(ROOT.resolve())['output_bytes'])
            minute=stack.enter_context(NativeMinuteJournal((OUT/'minute').resolve(),guard=guard))
            metrics=stack.enter_context(VenueJournal((OUT/'metrics').resolve(),guard=guard))
            reports=[];last_get=-float('inf')
            for r,start,end,coverage in plans:
                guard();wait=1.02-(time.monotonic()-last_get)
                if wait>0:time.sleep(wait)
                journal=minute if r.kind=='minute' else metrics
                binding=journal.window(r)
                n.require(journal.state(binding)['pages']==0,'N204_NO_DUPLICATE_CANARY_CAPTURE')
                received=wire.get(r.path,r.params());last_get=time.monotonic()
                state=journal.ingest(binding,received['raw'],observed_ms=received['receipt']['observed_at_ms'])
                rows=[r.normalize(x,observed_ms=received['receipt']['observed_at_ms'],
                    source_sha256=received['receipt']['response_sha256']) for x in received['rows']]
                rows=[x for x in rows if x is not None and start<=x['time']<end]
                expected=set(range(start,end,60000 if r.kind=='minute' else 300000))
                n.require({x['time'] for x in rows}==expected and len(rows)==len(expected),
                    'N204_CANARY_SOURCE_GAP_EMPTY_OR_DUPLICATE_NOT_EOF')
                overlap=readers[r.kind].page(r.instrument['inst_id'],start_ms=start,
                    end_ms=coverage['last_ms']+1,max_rows=16,max_bytes=256*n.MIB//1024)['table'].to_pylist()
                old={x['time']:x for x in overlap}
                n.require(set(old)=={x['time'] for x in rows if x['time']<=coverage['last_ms']},
                    'N204_FULL_EXPECTED_PUBLISHED_OVERLAP')
                for row in rows:
                    if row['time'] in old:
                        try:compare_overlap(r.kind,row,old[row['time']])
                        except Exception:
                            exclusive_json(OUT/'revision-quarantine.json',dict(kind=r.kind,symbol=row['symbol'],
                                time=row['time'],native_source_sha256=received['receipt']['response_sha256'],
                                accepted_manifest_sha256=MANIFEST_SHA,published_cursor_advanced=False))
                            raise
                audit=journal.audit(binding);guard()
                reports.append(dict(kind=r.kind,symbol=r.instrument['inst_id'],rows=len(rows),
                    overlap_rows=len(old),first_ms=min(expected),last_ms=max(expected),
                    next_oldest_unpublished_ms=end,remaining_before_now_ms=max(0,now-end),audit=audit,
                    private_binding=binding,private_state=state['status']))
                atomic_json(OUT/'progress.json',dict(status='N204_PRIVATE_CANARY_IN_PROGRESS',
                    completed=len(reports),total=len(plans),reports=reports,resources=latest))
            guard()
            actual=costs(cpu_millis=math.ceil(latest['cpu_seconds_charged']*1000),
                wall_millis=math.ceil((time.time()-STARTED)*1000),read_bytes=latest['read_bytes_charged'],
                output_bytes=latest['output_bytes']+reg['prep_output_debit'])
            ledger.settle(reservation['token'],actual=actual,growth_bytes=latest['output_bytes'],now_ms=clock())
            exclusive_json(OUT/'result.json',dict(status='N204_VENUE_PRIVATE_CANARY_PASS_NOT_COMMISSIONED',
                reports=reports,resources=latest,daily=ledger.report(now_ms=clock()),
                nonbook_archive_canary='BLOCKED_N201_FIT_STOP',timers_enabled=False,
                published_cursor_advanced=False,consumer_manifest_unchanged=sha(
                    n.RUNTIME/'storage/_primus_metadata/release_manifest.json')==MANIFEST_SHA,
                raw_deleted=0,environment_changed=False))
    except BaseException as exc:
        atomic_json(OUT/'failure.json',dict(status='N204_CANARY_STOPPED_RETAIN_ALL',
            error_type=type(exc).__name__,reason=str(exc)[:200],resources=latest,
            unresolved_work_reservation=reservation,published_cursor_advanced=False,
            timers_enabled=False,raw_deleted=0));raise
    finally:
        stop.set();signal.alarm(0);gc.collect()
        try:
            import pyarrow as pa
            pa.default_memory_pool().release_unused()
        except ImportError:pass


def prepare():
    """Freeze committed source and finite debits; never starts a worker/GET."""
    require_execution_profile()
    n.require(os.environ.get(n.APPROVAL_ENV)==n.OWNER_REPLY and os.getuid()==1000
        and not OUT.exists() and time.time()<DEADLINE-300,'N204_NEW_SCOPE_AND_FINITE_TIME')
    n.validate_activation(json.loads((n.RUN/'activation.json').read_bytes()),now=time.time())
    n.require(sha(n.RUN/'activation.json')==ACTIVATION_SHA
        and sha(n.RUN/'n203-v3/completion.json')==N203_SHA
        and sha(n.RUNTIME/'storage/_primus_metadata/release_manifest.json')==MANIFEST_SHA,
        'N204_ACTUAL_OWN_N203_PUBLICATION_PINS')
    failed=json.loads((ROOT/'failure.json').read_bytes())
    tests=json.loads((ROOT/'tests.json').read_bytes())
    prior=json.loads((ROOT/'started.json').read_bytes())
    scope_state=subprocess.check_output(['systemctl','show',prior['scope'],
        '-p','LoadState','-p','ActiveState'],text=True,timeout=15)
    n.require(failed['reason']=='N204_FULL_MATCHING_FIXTURES_PASS'
        and failed['unresolved_work_reservation'] is None and tests==dict(tests=8,
            failures=0,errors=8,skipped=0,fixture_network='DENIED')
        and 'ActiveState=inactive' in scope_state and not (ROOT/'shared-daily.sqlite').exists()
        and not (ROOT/'plan.json').exists(), 'N204_SETTLED_PRE_GET_NAMESPACE_FAILURE_ONLY')
    n.retry_allowed('N204',starts=1,terminal=True,costs_settled=True,
        reason='HARNESS_NAMESPACE',now=time.time(),clock=dict(deadline_epoch=DEADLINE))
    subprocess.run(['sudo','-n','/usr/bin/python3','-I','-B',
        '/etc/primus-hmd-volume/guard.py','--require-active'],check=True,timeout=30)
    host_admission(bulk=n.RUN,local=n.RUNTIME/'logs',headroom=True)
    n.require(subprocess.check_output(['git','branch','--show-current'],cwd=n.REPO,text=True).strip()
        =='feat/option-ingestion','N204_EXACT_PROJECT_BRANCH')
    roots=['tools/okx_overnight/night_n2_incremental.py','tests/__init__.py',
        *[m.replace('.','/')+'.py' for m in TESTS],
        'tests/liquidity_pilot/__init__.py','collectors/okx/liquidity_pilot/__init__.py']
    draft=closure(n.REPO,roots);files={}
    with tarfile.open(fileobj=io.BytesIO(subprocess.check_output(
        ['git','archive','--format=tar','HEAD','--',*sorted(draft)],cwd=n.REPO))) as archive:
        for item in archive:
            if item.isdir():continue
            n.require(item.isfile() and item.name in draft and item.size<=n.MIB,'N204_SOURCE_ASSET')
            files[item.name]=archive.extractfile(item).read()
    n.require(set(files)==set(draft) and all(files[k]==draft[k] for k in files),
        'N204_COMMITTED_MATCHING_CODE_ONLY_NO_DIRTY_BACKLOG')
    raw,pins=pack(files)
    OUT.mkdir(mode=0o750)
    for folder in ('_scratch','wire'):(OUT/folder).mkdir(mode=0o750)
    exclusive_bytes(OUT/'source.zip',raw)
    exclusive_json(OUT/'registration.json',dict(stage='N204',started_epoch=STARTED,deadline_epoch=DEADLINE,
        source_zip_sha256=sha(OUT/'source.zip'),source_sha256=pins,activation_sha256=ACTIVATION_SHA,
        relevant_n203_completion_sha256=N203_SHA,manifest_sha256=MANIFEST_SHA,
        prep_cpu_debit=180,prep_read_debit=128*n.MIB,prep_output_debit=16*n.MIB,
        retained_failed_source_sha256=sha(ROOT/'source.zip'),retained_prior_tests=tests,
        previous_exec_exit_code=1,previous_exec_wall_seconds_upper_bound=2,
        technical_corrective_reason='HARNESS_NAMESPACE',previous_scope_state=scope_state,
        caps=n.CAPS['N204'],policy_sha256=policy_sha(),worker_starts=1,
        timers_enabled=False,raw_deleted=0,scope='VENUE_REST_CANARY_ONLY_NOT_FULL_N204_ACCEPTANCE'))
    print(json.dumps(dict(status='N204_FROZEN_NOT_STARTED',source_zip_sha256=sha(OUT/'source.zip'),
        members=len(pins),deadline_epoch=DEADLINE)))


if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser();parser.add_argument('--prepare',action='store_true',required=True)
    parser.parse_args();prepare()
