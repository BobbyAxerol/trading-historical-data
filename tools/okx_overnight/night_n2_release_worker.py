"""Finite offline N203 private preparation; never grants ACL or publishes."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
import threading
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.history_ingest import encoded
from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_snapshot_catalog import header, FORMAT
from storage_manifest import write_release_manifest, validate_accepted_release_manifest
from tools.okx_overnight import night_n2 as n, a1_meter as meter
from tools.okx_overnight.authority import exclusive_json, host_admission
from tools.okx_overnight import n03_artifact as artifact, n03_package as package
from tools.okx_overnight import night_n2_release_data as data

TESTS = ('tests.test_storage_manifest', 'tests.test_package_namespace', 'tests.test_data_loader_parquet',
    'tests.test_okx_venue_reader', 'tests.test_okx_venue_views', 'tests.test_okx_n2_release_data',
    'tests.test_okx_snapshot_catalog', 'tests.test_okx_overnight_n03_artifact',
    'tests.test_okx_overnight_n03_acl')


def fixture_program(installed, source, arrow_version):
    return '''import sys,json,unittest,importlib.metadata
sys.path[:0]=%r
import data_loader,storage_manifest,loaders.okx_venue
for module in (data_loader,storage_manifest,loaders.okx_venue):
 assert module.__file__.startswith(%r),'installed wheel origin required'
versions={k:importlib.metadata.version(k) for k in ('duckdb','pandas','pyarrow')}
assert versions=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':%r}
result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(status='INSTALLED_N2_WHEEL_REGRESSION_RESULT',tests=result.testsRun,
 failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped),codec_versions=versions)))
sys.exit(0 if result.wasSuccessful() and not result.skipped and result.testsRun>=80 else 1)
''' % ([str(installed), str(source)], str(installed)+'/', arrow_version, TESTS)


def metadata(shadow, reports, reg, wheel):
    """Private accepted-looking descriptors are NOT a live manifest release."""
    before = json.loads(Path('/storage-before.json').read_bytes())
    result = json.loads(json.dumps(validate_accepted_release_manifest(before)))
    entries = []; proof = dict(status='N203_LINKED_VENUE_QUALIFICATION',
        n202_result_sha256=reg['n202_result_sha256'], core5_result_sha256=reg['core5_result_sha256'],
        excluded_whole_series=reg['excluded_ids'], full_history=False, historical_pit=False,
        nonbook_acceptance_pass=False)
    for dataset, report in reports.items():
        folder = shadow/data.prefix(dataset); index = folder/'index.sqlite'
        package.write_new(folder/'qualification.json', encoded(proof)+b'\n')
        quality = dict(source_history_complete=False, historical_pit_proved=False,
            membership_basis='CURRENT_REGISTRY_IDS_WITH_HISTORICAL_BARS_NOT_PIT',
            whole_series_exclusions=reg['excluded_ids'], accepted_series=report['series'],
            qualification=dict(path=data.prefix(dataset)+'/qualification.json', sha256=sha(folder/'qualification.json')),
            unsupported_taker_ratio='NULL_NOT_QUALIFIED', missing_values='NO_FILL',
            known_time='MODELED_NOT_OBSERVED_PUBLICATION')
        lineage = folder/'provenance.jsonl'
        if lineage.exists() and lineage.stat().st_size:
            quality['feature_provenance'] = dict(path=data.prefix(dataset)+'/provenance.jsonl',
                sha256=sha(lineage), bytes=lineage.stat().st_size,
                meaning='COMMON_SOURCE_SHA256_ADDRESSES_CANONICAL_LINEAGE_NOT_SINGLE_NATIVE_RESPONSE')
        descriptor = dict(contract=data.CONTRACT, dataset_id=dataset, status='ACCEPTED_PUBLIC_VENUE_SNAPSHOT',
            source_proof_verified=True, consumer_released=True, amount_scale=18 if dataset == data.DAILY_ID else 24,
            quality=quality, index=dict(path=data.prefix(dataset)+'/index.sqlite', sha256=sha(index), bytes=index.stat().st_size))
        package.write_new(folder/'release.json', encoded(descriptor)+b'\n')
        ref = dict(path=data.prefix(dataset)+'/release.json', sha256=sha(folder/'release.json'))
        raw = encoded(header(dataset, data.CONTRACT))+b'\n'+encoded(ref)+b'\n'
        package.write_new(folder/'snapshots.jsonl', raw)
        catalogue = dict(path=data.prefix(dataset)+'/snapshots.jsonl', sha256=sha(folder/'snapshots.jsonl'),
            bytes=len(raw), entries=1, format=FORMAT)
        entry = dict(dataset_id=dataset, canonical_schema_version='okx-venue-native-decimal-v1',
            partition_layout_version='immutable-sorted-shards-v1', supported_loader_contract_versions=[data.CONTRACT],
            source_report_reference=quality['qualification']['path'], release_index_reference=ref,
            snapshot_catalog_reference=catalogue, reader_artifact_reference=wheel)
        n.require(not any(e['dataset_id'] == dataset for e in result['datasets']), 'N203_INITIAL_DATASETS_ONLY')
        entries.append(entry)
    result['datasets'].extend(entries)
    if data.CONTRACT not in result['storage']['supported_loader_contract_versions']:
        result['storage']['supported_loader_contract_versions'].append(data.CONTRACT)
    result['updated_at'] = dt.datetime.now(dt.timezone.utc).isoformat()
    write_release_manifest(shadow, result)
    return entries


def main():
    os.umask(0o027); out = Path('/out'); reg = json.loads((out/'registration.json').read_bytes())
    group = meter.own_cgroup(); logical = 0; latest = {}; last = -float('inf'); stop = threading.Event()
    expected = {'cpu.max':'100000 100000','memory.max':str(2*n.GIB),'memory.swap.max':'0','pids.max':'128'}
    n.require(all((group/k).read_text().strip() == v for k,v in expected.items()), 'N203_EXACT_WORKER_LIMITS')
    def fixed():
        n.require(sha('/activation.json') == reg['activation_sha256'] and sha('/source.zip') == reg['source_zip_sha256']
            and sha(n.RUNTIME/'storage/_primus_metadata/release_manifest.json') == reg['manifest_sha256']
            and sha('/identity.json') == reg['identity_sha256'] and sha('/policy.json') == reg['policy_sha256']
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT,
            'N203_FRESH_APPROVAL_INPUT_BOOT_PINS')
        host_admission(bulk=out, local='/local-check', headroom=False)
        n.require(monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy'], 'N203_MONITOR_STOP')
    def guard():
        nonlocal latest,last
        n.require(time.time() < reg['deadline_epoch']-60, 'N203_SAME_STAGE_DEADLINE')
        if time.monotonic()-last < 1: return
        observed = meter.process_measurement(); stats = dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())
        allocation = meter.allocation(out)
        cpu = reg['cpu_debit']+max(observed['process_tree_cpu_seconds'],int(stats['usage_usec'])/1e6)
        reads = reg['read_debit']+observed['process_io']['rchar']+logical
        n.require(cpu < 3540 and reads < 128*n.GIB-8*n.MIB
            and allocation['output_bytes']+reg['output_debit'] < n.GIB-8*n.MIB
            and allocation['temp_bytes'] <= n.GIB, 'N203_CUMULATIVE_RESOURCE_CAPS')
        fixed(); last=time.monotonic()
        latest=dict(cpu_seconds_charged=cpu,read_bytes_charged=reads,**allocation,
            process_peak_rss_kib=observed['process_peak_rss_kib'],
            cgroup_memory_current_bytes=int((group/'memory.current').read_text()))
        atomic_json(out/'progress.json',dict(status='N203_PRIVATE_PREPARATION_NOT_PUBLIC',epoch=time.time(),**latest))
    def charge(count):
        nonlocal logical
        n.require(type(count) is int and count>=0,'N203_NONNEGATIVE_IO');logical+=count;guard()
    def abort(*_): raise TimeoutError('N203_FINITE_OR_WATCHDOG_STOP')
    for sig in (signal.SIGALRM,signal.SIGTERM,signal.SIGXCPU,signal.SIGUSR1):signal.signal(sig,abort)
    signal.alarm(max(1,int(reg['deadline_epoch']-time.time()-60)))
    remaining=int(3600-reg['cpu_debit']);resource.setrlimit(resource.RLIMIT_CPU,(remaining-60,remaining-5))
    def watch():
        while not stop.wait(10):
            try:fixed()
            except Exception:os.kill(os.getpid(),signal.SIGUSR1);return
    try:
        n.require({line.split(':')[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]} == {'lo'},
                  'N203_OFFLINE_NETNS')
        n.validate_activation(json.loads(Path('/activation.json').read_bytes()),now=time.time())
        for name,pin in reg['source_sha256'].items():n.require(sha(Path('/tmp/source')/name)==pin,'N203_FROZEN_SOURCE_MEMBER')
        guard();threading.Thread(target=watch,daemon=True).start()
        with ExitStack() as stack:
            for path in ['/locks/maintenance__single_heavy.lock',*[f'/lease-{i}.lock' for i in range(4)]]:
                h=stack.enter_context(open(path,'r+'));fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
            work=out/'work';work.mkdir(mode=0o750);scratch=out/'_scratch';scratch.mkdir(exist_ok=True,mode=0o750)
            source=Path('/tmp/source');build=work/'build-source';build.mkdir(mode=0o750)
            for name in ('pyproject.toml','README.md','requirements-build.lock',*reg['reader_sha256']):
                package.write_new(build/name,(source/name).read_bytes())
            backend=artifact.extract_backend(Path('/wheelhouse'),(source/'requirements-build.lock').read_bytes(),
                work/'backend',guard=guard,charge=charge)
            wheels=work/'wheel';wheels.mkdir(mode=0o750)
            code='import sys;sys.path.insert(0,'+repr(str(work/'backend'))+');import setuptools.build_meta as b;print(b.build_wheel('+repr(str(wheels))+'))'
            package.child([sys.executable,'-I','-S','-B','-c',code],work/'build.log',cwd=build,tmp=scratch,
                guard=guard,charge=charge,timeout=120,read_reserve=512*n.MIB)
            wheel=wheels/f'primus_historical_market_data-{reg["version"]}-py3-none-any.whl'
            audited=artifact.audit_wheel(wheel,reader_pins=reg['reader_sha256'],version=reg['version'],guard=guard,charge=charge)
            installed=work/'installed'
            package.child([sys.executable,'-I','-B','-m','pip','install','--no-index','--no-deps','--no-compile',
                '--target',str(installed),str(wheel)],work/'install.log',cwd=build,tmp=scratch,
                guard=guard,charge=charge,timeout=120,read_reserve=512*n.MIB)
            package.child([sys.executable,'-I','-B','-c',fixture_program(installed,source,'20.0.0')],work/'fixtures.log',
                cwd=source,tmp=scratch,guard=guard,charge=charge,read_reserve=4*n.GIB)
            tests=package.last_json(work/'fixtures.log',guard=guard,charge=charge)
            n.require(tests['failures']==tests['errors']==tests['skipped']==0,'N203_INSTALLED_REGRESSION_PASS')
            for path,pin in ((Path('/r2accepted/private-index.sqlite'),reg['private_index_sha256']),
                             (Path('/minute/journal/journal.sqlite'),reg['minute_journal_sha256'])):
                charge(path.stat().st_size);n.require(sha(path)==pin,'N203_ACCEPTED_INPUT_INDEX_PIN')
            reports=data.build(work/'shadow',Path('/r2accepted'),Path('/minute'),guard=guard,charge=charge)
            public_wheel=work/'shadow'/data.prefix(data.OHLCV_ID)/wheel.name
            package.write_new(public_wheel,wheel.read_bytes())
            wheel_ref=dict(path=str(public_wheel.relative_to(work/'shadow')),sha256=audited['sha256'],version=reg['version'])
            entries=metadata(work/'shadow',reports,reg,wheel_ref)
            # Exercise the real SDK against the complete private root, not a
            # synthetic provider response or a private-state reader fallback.
            probe='''import sys,json
sys.path[:0]=%r
from data_loader import CryptoOKX1m,OKXFuturesMetrics5m,OKXDailyMatrix
root=%r
results=[]
for cls,symbol in ((CryptoOKX1m,'ETH-USDT-SWAP'),(OKXFuturesMetrics5m,'ETH-USDT-SWAP'),(OKXDailyMatrix,'ETH-USDT-SWAP')):
 r=cls(storage_root=root);c=r.coverage(symbol);q=dict(start_ms=c['first_ms'],end_ms=c['first_ms']+86400000,max_rows=16,max_bytes=262144)
 a=r.page(symbol,**q);assert a['rows']>0
 if a['cursor']:
  b=r.page(symbol,**q,cursor=a['cursor']);assert b['rows'] and b['table']['time'][0].as_py()>a['table']['time'][-1].as_py()
 results.append(dict(dataset_id=r.DATASET_ID,rows=c['rows'],page_rows=a['rows'],snapshot_id=r.snapshot_id))
print(json.dumps(dict(status='PRIVATE_REAL_N2_SDK_QUERY_PASS',queries=results)))
''' % ([str(installed)],str(work/'shadow'))
            package.child([sys.executable,'-I','-B','-c',probe],work/'queries.log',cwd=build,tmp=scratch,
                guard=guard,charge=charge,read_reserve=2*n.GIB)
            queries=package.last_json(work/'queries.log',guard=guard,charge=charge);guard()
            exclusive_json(out/'prepared.json',dict(status='N203_PRIVATE_PREPARATION_PASS_NOT_PUBLICATION',
                registration_sha256=sha(out/'registration.json'),reports=reports,entries=entries,wheel=wheel_ref,
                artifact=audited,backend=backend,tests=tests,queries=queries,resources=latest,
                consumer_released=False,network_requests=0,raw_deleted=0))
    except BaseException as exc:
        atomic_json(out/'failure.json',dict(status='N203_STOPPED_NOT_PUBLISHED',error_type=type(exc).__name__,
            reason=str(exc)[:240],resources=latest,process_measurement=meter.process_measurement(),
            consumer_released=False,network_requests=0,raw_deleted=0));raise
    finally:stop.set();signal.alarm(0)


if __name__=='__main__':main()
