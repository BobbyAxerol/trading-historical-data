"""Normal-slot, offline, finite converter fixtures + authentic-prefix probe.

NOT a T1 recovery launcher. Keeps original/raw/partials/checkpoints immutable.
No GET, image build, acceptance/publication or new capture generation.
"""
import argparse
from contextlib import ExitStack
import hashlib
import io
import itertools
import json
import math
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
import zipfile

from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight import authority as a
from tools.okx_overnight.a1_meter import allocation, own_cgroup, process_io
from tools.okx_overnight.n02_bundle import closure, pack
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight.control import TESTS, safe_observation
from tools.run_okx_nonbook_t1_20261112 import OUTPUT, IMAGE
from tools.resume_okx_nonbook_t1_r4_20261112 import locked

MIB=1024**2
SUITE=['tests.test_okx_nonbook_batch','tests.test_okx_batch_probe']


def memory_snapshot(cgroup, sampled_peak):
    """Older kernels lack memory.peak; missing telemetry is not a codec error.

    Keep kernel memory.max/swap gates mandatory. Report UNKNOWN for the exact
    cgroup peak and distinguish the sampled cgroup maximum and process RSS.
    """
    peak=Path(cgroup)/'memory.peak'
    return dict(memory_peak_bytes=int(peak.read_text()) if peak.is_file() else None,
        memory_peak_basis='KERNEL_CGROUP_PEAK' if peak.is_file() else 'UNAVAILABLE_ON_THIS_KERNEL',
        memory_sampled_peak_bytes=sampled_peak,
        process_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024)


def sample_and_compare(work, doc, guard):
    """Prefix is labelled, never original archive EOF or market-wide proof."""
    import pyarrow.parquet as pq
    from collectors.okx.nonbook_archive import encode_zip as old
    from collectors.okx.nonbook_batch import encode_zip as new
    from collectors.okx.nonbook_t1_capture import PROFILES
    from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
    task=doc['task'];source=Path(doc['raw_path']);profile=PROFILES[task['module']]
    require(source.stat().st_size==doc['raw_bytes'] and sha(source)==doc['raw_sha256'], 'OPT_RAW_PIN')
    selected=work/'authentic-prefix.zip';count=0
    with zipfile.ZipFile(source) as archive,zipfile.ZipFile(selected,'x',compression=zipfile.ZIP_DEFLATED) as result:
        member=archive.infolist()[0]
        with archive.open(member) as incoming,result.open(member.filename,'w') as outgoing:
            line=incoming.readline(65537);require(len(line)<=65536,'OPT_HEADER_CAP');outgoing.write(line)
            while count<32768:
                guard();line=incoming.readline(65537)
                if not line:break
                require(len(line)<=65536,'OPT_ROW_LINE_CAP');outgoing.write(line);count+=1
    require(count==32768,'OPT_EXPECTED_AUTHENTIC_PREFIX')
    item=dict(task,content_sha256=sha(selected))
    bucket=task['bucket_ms']
    common=dict(start_ms=bucket,end_ms=bucket+86400000,observed_ms=int(time.time()*1000),
        guard=guard,output_cap=48*MIB,ledger_cap_bytes=8*MIB)
    measurements={};reports={}
    for name,encoder in [('legacy',old),('batched',new)]:
        begun=time.monotonic();cpu=time.process_time();before=process_io()
        report=encoder(selected,item,work/name,profile,**common,
            **(dict(numeric_profile=NONBOOK_NUMERIC_PROFILE) if name=='legacy' else {}))
        reports[name]=report;after=process_io()
        measurements[name]=dict(wall_seconds=time.monotonic()-begun,cpu_seconds=time.process_time()-cpu,
            rows=report['selected_rows'],parts=len(report['parts']),parquet_bytes=sum(p['bytes'] for p in report['parts']),
            ledger_bytes=report['private_ledger_bytes'],process_io_delta={k:after[k]-before[k] for k in before})
    def rows(name):
        for ref in reports[name]['parts']:
            with pq.ParquetFile(work/name/ref['path']) as reader:
                for batch in reader.iter_batches(batch_size=512,use_threads=False):
                    yield from batch.to_pylist()
    missing=object();compared=0
    for left,right in itertools.zip_longest(rows('legacy'),rows('batched'),fillvalue=missing):
        require(left is not missing and right is not missing and left==right,'OPT_ALL_FIELDS_EXACT_AGREEMENT')
        compared+=1
        if compared%256==0:guard()
    require(compared==count,'OPT_ALL_ROWS_COMPARED')
    with sqlite3.connect(work/'legacy/events.sqlite') as left,sqlite3.connect(work/'batched/events.sqlite') as right:
        for table,order in [('events','event_key'),('revisions','ordinal')]:
            sql=f'SELECT * FROM {table} ORDER BY {order}'
            for lv,rv in itertools.zip_longest(left.execute(sql),right.execute(sql),fillvalue=missing):
                require(lv is not missing and rv is not missing and lv==rv,'OPT_PRIVATE_LEDGER_EXACT_AGREEMENT')
    for key in ('source_rows','selected_rows','same_value_duplicate_rows','conflicting_revision_rows'):
        require(reports['legacy'][key]==reports['batched'][key],'OPT_COUNTS_AGREE')
    return dict(status='AUTHENTIC_PREFIX_DIFFERENTIAL_PASS_NOT_FULL_FILE_ACCEPTANCE',
        original_raw_sha256=doc['raw_sha256'],sample_zip_sha256=sha(selected),source_member=member.filename,
        original_archive_eof_verified=False,sampled_physical_lines=count,all_fields_exact_rows_compared=compared,
        private_ledger_exact=True,measurements=measurements,
        wall_speedup=measurements['legacy']['wall_seconds']/measurements['batched']['wall_seconds'],
        file_count_reduction=measurements['legacy']['parts']/measurements['batched']['parts'],
        sample_order='LEGACY_THEN_BATCHED_NO_COLD_CACHE_CLAIM',consumer_released=False)


def inside(work):
    work=Path(work);doc=json.loads((work/'authority.json').read_bytes());cg=own_cgroup()
    require(os.getuid()==1000 and all((cg/k).read_text().strip()==v for k,v in
        {'cpu.max':'100000 100000','memory.max':str(2*a.GIB),'memory.swap.max':'0','pids.max':'128'}.items()),
        'OPT_REAL_RESOURCE_LIMITS')
    require(cg.parent.name=='primus-build.slice' and os.readlink('/proc/self/ns/net')!=doc['host_netns'],
        'OPT_SHARED_SLICE_AND_NETWORK_ISOLATION')
    require({line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]
        if ':' in line}=={'lo'},'OPT_NO_NETWORK')
    started=time.monotonic();ended=threading.Event();resource.setrlimit(resource.RLIMIT_CPU,(230,240));signal.alarm(285)
    next_check=0.0;sampled_peak=0
    def cpu():return int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def guard():
        # This callback is also invoked for each CSV line. Walking the entire
        # frozen source/test output tree per line measures the guard, not the
        # codec. Keep the same hard limits/watchdog; sample costly filesystem
        # accounting at most twice per second for BOTH compared converters.
        nonlocal next_check,sampled_peak
        now=time.monotonic()
        if now<next_check:return
        next_check=now+0.5
        current=int((cg/'memory.current').read_text());sampled_peak=max(sampled_peak,current)
        require(current<2*a.GIB,'OPT_MEMORY_HARD_CAP')
        require(now-started<280 and time.time()<doc['deadline_epoch']-60 and cpu()<230,
            'OPT_OLD_PHASE_CPU_WALL_CAP')
        require(process_io()['rchar']<a.GIB and allocation(work)['output_bytes']<64*MIB,'OPT_READ_OUTPUT_CAP')
    def watchdog():
        while not ended.wait(2):
            try:guard()
            except Exception:os._exit(124)
    threading.Thread(target=watchdog,daemon=True).start()
    try:
        suite=unittest.defaultTestLoader.loadTestsFromNames(SUITE)
        tests=unittest.TextTestRunner(verbosity=1).run(suite)
        require(tests.wasSuccessful() and not tests.skipped,'OPT_MATCHING_REGRESSION_PASS')
        report=sample_and_compare(work,doc,guard)
        report.update(tests_run=tests.testsRun,skipped=len(tests.skipped),unit_cpu_seconds=cpu(),
            unit_wall_seconds=time.monotonic()-started,**memory_snapshot(cg,sampled_peak),
            retained_allocation=allocation(work),process_io=process_io(),network_requests=0,raw_deleted=0)
        atomic_json(work/'measurement.json',report);print(json.dumps(report,sort_keys=True),flush=True)
    finally:ended.set();signal.alarm(0)


def run():
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved' and os.getuid()==1000,
        'OPT_OWNER_APPROVAL_AND_BOBBY');normal_slot()
    owner=json.loads((a.RUN/'activation.json').read_bytes());a.validate_activation(owner,now=time.time())
    require(time.time()+360<a.ACTIVATED+28800,'OPT_INSIDE_ORIGINAL_N01_DEADLINE')
    launch=json.loads((a.RUN/'n01-a1-launch.json').read_bytes())
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',launch['container_id']],text=True))[0]
    failure=json.loads((a.RUN/'n01-a1-failure.json').read_bytes())
    require(actual['Id']==launch['container_id'] and actual['Image']==IMAGE and actual['RestartCount']==0
        and actual['State']['Status']=='exited' and actual['State']['ExitCode']==1
        and not any(actual['State'][k] for k in ('Running','OOMKilled','Dead','Restarting','Paused','Error'))
        and failure['reason']=='NONBOOK_PART_CAP','OPT_STOPPED_WRITER_NOT_RECOVERY_AUTHORITY')
    a.host_admission(bulk=a.RUN,local=a.RUNTIME/'logs')
    number=1+len(list(a.RUN.glob('converter-probe-*-authority.json')))
    work=a.RUN/f'converter-probe-{number}';require(not work.exists(),'OPT_NEW_EVIDENCE_ONLY')
    original=json.loads((OUTPUT/'registration.json').read_bytes())
    checkpoint=json.loads((OUTPUT/'n01-a1-checkpoint.json').read_bytes());done={r['logical_file_key'] for r in checkpoint['files']}
    task=next(t for t in original['tasks'] if t['logical_file_key'] not in done)
    ledger=json.loads((a.RUN/'n01-ledger.json').read_bytes());require(ledger['cpu_seconds_charged']>=29237,'OPT_SETTLED_COSTS')
    with ExitStack() as stack:
        locked(stack)
        with sqlite3.connect((OUTPUT/'download/downloads.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as db:
            raw_sha,raw_bytes,state=db.execute('SELECT raw_sha,raw_bytes,state FROM tasks WHERE k=?',
                (task['logical_file_key'],)).fetchone()
        require(state=='CAPTURED','OPT_EXACT_RAW_ALREADY_CAPTURED')
        work.mkdir(mode=0o750);(work/'tmp').mkdir()
        # AST closure cannot discover subprocess script paths or legacy
        # top-level imports from the liquidity fixture's injected directory.
        # Freeze these explicit dynamic roots too, rather than skipping tests.
        raw,pins=pack(closure(a.REPO,['tools/okx_overnight/batch_probe.py',
            'tools/plan_okx_nonbook_recovery.py','collectors/okx/liquidity_pilot/liquidity.py',
            'collectors/okx/liquidity_pilot/liquidity_parquet.py',
            'collectors/okx/liquidity_pilot/reader_candidate.py',
            *[x.replace('.','/')+'.py' for x in SUITE]]))
        a.exclusive_bytes(work/'source.zip',raw)
        doc=dict(status='FINITE_OFFLINE_CONVERTER_PROBE_NOT_CAPTURE_RETRY',phase='N01',
            activation_sha256=sha(a.RUN/'activation.json'),failure_sha256=sha(a.RUN/'n01-a1-failure.json'),
            checkpoint_sha256=sha(OUTPUT/'n01-a1-checkpoint.json'),source_sha256=pins,source_zip_sha256=sha(work/'source.zip'),
            prior_cpu_seconds=ledger['cpu_seconds_charged'],preparation_cpu_seconds_debit=60,
            task=task,raw_path=str(OUTPUT/'download/blobs'/f'{raw_sha}.zip'),raw_sha256=raw_sha,raw_bytes=raw_bytes,
            deadline_epoch=a.ACTIVATED+28800,host_netns=os.readlink('/proc/self/ns/net'),
            cpu_seconds_cap=240,wall_seconds_cap=300,read_bytes_cap=a.GIB,output_bytes_cap=64*MIB,network_requests=0)
        a.exclusive_json(work/'authority.json',doc);a.exclusive_json(a.RUN/f'converter-probe-{number}-authority.json',doc)
        bootstrap=("import hashlib,sys,zipfile;from pathlib import Path;"
            f"w=Path({str(work)!r});p=w/'source.zip';assert hashlib.sha256(p.read_bytes()).hexdigest()=={doc['source_zip_sha256']!r};"
            "z=zipfile.ZipFile(p);assert len(z.namelist())==len(set(z.namelist()));"
            "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
            "z.extractall(w/'source');sys.path.insert(0,str(w/'source'));"
            "from tools.okx_overnight.batch_probe import inside;inside(w)")
        unit=f'primus-hmd-okx-n-20261113-converter-probe-{number}'
        props=['Slice=primus-build.slice','CPUQuota=100%','MemoryHigh=1536M','MemoryMax=2G','MemorySwapMax=0',
            'TasksMax=128','RuntimeMaxSec=300','TimeoutStopSec=5','KillMode=control-group','Restart=no',
            'PrivateNetwork=yes','PrivateTmp=yes','NoNewPrivileges=yes','ProtectSystem=strict','ProtectHome=read-only',
            f'ReadWritePaths={work}']
        cmd=['sudo','-n','systemd-run',f'--unit={unit}','--wait','--pipe','--collect','--uid=1000','--gid=1000',
            f'--working-directory={work}',*['--property='+p for p in props],
            '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OPENBLAS_NUM_THREADS=1','--setenv=OMP_NUM_THREADS=1',
            f'--setenv=TMPDIR={work}/tmp','/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',bootstrap]
        a.exclusive_json(work/'command.json',dict(argv=cmd))
        result=subprocess.run(cmd,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=330)
        a.exclusive_bytes(work/'output.log',result.stdout[:16*MIB])
        measured=json.loads((work/'measurement.json').read_bytes()) if (work/'measurement.json').exists() else None
        charge=60+(math.ceil(measured['unit_cpu_seconds'])+2 if measured else 240)
        receipt=dict(status='CONVERTER_PROBE_PASS_NOT_DEPLOYED' if result.returncode==0 and measured else 'PROBE_FAILED_RETAINED',
            returncode=result.returncode,measurement_sha256=sha(work/'measurement.json') if measured else None,
            cpu_seconds_charged=charge,read_bytes_charged=a.GIB,network_requests=0,raw_deleted=0,
            authority_sha256=sha(work/'authority.json'),source_zip_sha256=doc['source_zip_sha256'])
        a.exclusive_json(work/'result.json',receipt)
        ledger['cpu_seconds_charged']+=charge
        ledger.setdefault('optimization_probes',[]).append(dict(path=str(work/'result.json'),sha256=sha(work/'result.json')))
        atomic_json(a.RUN/'n01-ledger.json',ledger)
        print(result.stdout.decode(errors='replace')[-16000:]);print(json.dumps(receipt,sort_keys=True))
        require(result.returncode==0 and measured is not None,'OPT_PROBE_NOT_PASS_NO_DEPLOYMENT')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--run-approved',action='store_true',required=True)
    parser.parse_args();run()
