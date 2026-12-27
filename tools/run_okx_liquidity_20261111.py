"""Named one-use ETH liquidity packet launcher; no images built or pulled.

--check is read-only. --start-approved freezes only new reviewed source and
starts one finite low-resource container. Existing converter/R pins untouched.
No generic args, mutable source binds, automatic retry, scheduler or publication.
"""
import argparse
import base64
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
OUTPUT=RUNTIME/'state/okx_historical/phase_eth_liquidity/20261111-v1'
LOGS=RUNTIME/'logs/okx_liquidity/20261111-v1'
PROBE=RUNTIME/'state/okx_historical/phase_rfq_nitro_probe/20261111T075532Z'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
NAME='primus-hmd-eth-liquidity-20261111-v1'
SOURCES={
    'liquidity.py':'collectors/okx/liquidity_pilot/liquidity.py',
    'liquidity_ws.py':'collectors/okx/liquidity_pilot/liquidity_ws.py',
    'liquidity_parquet.py':'collectors/okx/liquidity_pilot/liquidity_parquet.py',
    'liquidity_samples.py':'collectors/okx/liquidity_pilot/liquidity_samples.py',
    'worker.py':'tools/okx_liquidity_worker.py',
}
R_QUEUE=RUNTIME/'state/okx_historical/phase_h10_r_pending/20261111-r-optimization-v3/config.json'
R_QUEUE_SHA='8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051'
R3_ID='ad9698b0a199bd4b5b907fc431e82fef659adba0a050885adf673c2fdb1cf5b4'
R3_LEDGER_SHA='f8de3b9199abab57f88414df0b734d27378b587920fb0dc3a65772ec6b7f281b'
R3_PAGE_SHA='f097808abff5d0d7dc344c70cbcb1288dfa3673df00b95648a59bfa80c83e78b'


def validate_r4_metadata(inspected, previous, launched, result, meta, counts, packet, now):
    """Only the reviewed settled r3 cursor failure, never a generic retry."""
    state=inspected['State'];host=inspected['HostConfig'];config=inspected['Config']
    expected_error=['rfq_history: Stop: provider RFQ older cursor not exclusive/advancing']
    if (inspected['Id']!=R3_ID or launched['container_id']!=R3_ID
            or state['Status']!='exited' or state['ExitCode']!=1 or state['OOMKilled']
            or state.get('Running') or state.get('Paused') or state.get('Restarting')
            or inspected['Image']!=IMAGE or config.get('User')!='1000:1000'
            or config.get('Entrypoint')!=['python']
            or host['NanoCpus']!=1000000000 or host['Memory']!=1073741824
            or host['MemorySwap']!=1073741824 or host['PidsLimit']!=128
            or host['RestartPolicy']['Name']!='no' or not host['ReadonlyRootfs']
            or host.get('CapDrop')!=['ALL'] or 'no-new-privileges' not in host.get('SecurityOpt',[])
            or previous['packet']!=packet or result.get('status')!='STOPPED_RETAINED'
            or result.get('errors')!=expected_error or result.get('remaining_unmaterialized')!=82541
            or result.get('requests')!={'rfq':739,'candles':617,'live':59}
            or counts!={'requests':1415,'records':180650,'parts':86}
            or meta.get('started')!=1794388074.7068925 or meta.get('network_charged')!=29146869
            or meta.get('ws_connections')!=2 or not meta.get('probe_adopted')
            or meta.get('rfq_history')!=result.get('rfq_history')
            or meta['rfq_history'].get('cursor')!='567101343236902912'
            or meta['rfq_history'].get('pages')!=766
            or now>=meta['started']+packet['history_seconds']):
        raise SystemExit('exact settled r3 cursor/accounting/resource/deadline proof required')
    mounts={x['Destination']:(x['Source'],x['RW'],x['Type']) for x in inspected['Mounts']}
    expected={'/output':(str(OUTPUT),True,'bind'),'/log':(str(LOGS),True,'bind'),
              '/probe':(str(PROBE),False,'bind'),
              '/monitor':(str(RUNTIME/'state/monitoring'),False,'bind'),
              '/volume-identity.json':('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json',False,'bind')}
    if mounts!=expected or len(inspected['Mounts'])!=len(expected):
        raise SystemExit('r3 mounts changed; no recovery')


def sha(path):
    result=hashlib.sha256()
    with Path(path).open('rb') as handle:
        for chunk in iter(lambda:handle.read(1024*1024),b''):
            result.update(chunk)
    return result.hexdigest()


def main():
    parser=argparse.ArgumentParser()
    group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true')
    group.add_argument('--start-approved',action='store_true')
    group.add_argument('--resume-pre-network-approved',action='store_true',
                       help='exact retained initial pre-network RFQ-ID adoption failure only')
    group.add_argument('--resume-schema-approved',action='store_true',
                       help='exact r1 Parquet child-name failure; preserve reservations/checkpoint')
    group.add_argument('--resume-sample-isolation-approved',action='store_true',
                       help='exact settled r2 optional provider-sample qualification stop only')
    group.add_argument('--check-rfq-overlap',action='store_true',
                       help='read-only exact r3 recovery proof and matching tests')
    group.add_argument('--resume-rfq-overlap-approved',action='store_true',
                       help='one-use reviewed r3 boundary-overlap correction and backlog drain')
    args=parser.parse_args()
    if os.getuid()!=1000 or Path.cwd().resolve()!=REPO:
        raise SystemExit('exact Bobby checkout only')
    if subprocess.check_output(['git','branch','--show-current'],text=True).strip()!='feat/option-ingestion':
        raise SystemExit('wrong branch')
    # Root-owned guard must be observed in the real host namespace; sandbox
    # sentinel UID65534 is NOT a reason to alter policy or weaken ownership.
    checked=subprocess.run(['/usr/bin/python3','-I','-B','tools/hmd_volume_guard.py','--require-active'],
                           check=True,capture_output=True,text=True)
    guard=json.loads(checked.stdout)
    if guard['status']!='ACTIVE_BINDINGS_VERIFIED':
        raise SystemExit('active volume required')
    packet=json.loads((REPO/'configs/liquidity_pilot/eth_20261111.packet.json').read_text())
    if packet['gate']!='OWNER_APPROVED_ETH_RFQ_NITRO_FINITE_PILOT_20261111':
        raise SystemExit('wrong packet')
    health=json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    age=dt.datetime.now(dt.timezone.utc).timestamp()-dt.datetime.fromisoformat(health['updated_at']).timestamp()
    if health.get('status')!='pass' or health.get('blocked_checks') or not 0<=age<=180:
        raise SystemExit('fresh passing Discord monitor required')
    if OUTPUT.exists() and not (args.resume_pre_network_approved or args.resume_schema_approved or args.resume_sample_isolation_approved
                               or args.resume_rfq_overlap_approved or args.check_rfq_overlap):
        raise SystemExit('one-use packet already registered; inspect checkpoint, never reset/relaunch')
    if subprocess.run(['sudo','-n','docker','image','inspect',IMAGE],stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL).returncode:
        raise SystemExit('existing pinned image missing; no pull permitted')
    # Tiny network-free stdlib regression; no heavy build-slot work or third-
    # party test suite. Shared resource-heavy build slot is never bypassed.
    test_env=dict(os.environ,HMD_LIQUIDITY_FIXTURE_ROOT=str(PROBE))
    if args.resume_rfq_overlap_approved or args.check_rfq_overlap:
        test_env['HMD_LIQUIDITY_RETAINED_ROOT']=str(OUTPUT)
    test=subprocess.run(['/usr/bin/python3','-B','-m','unittest','tests.liquidity_pilot.test_liquidity'],
                        capture_output=True,timeout=30,env=test_env)
    if test.returncode:
        sys.stderr.buffer.write(test.stderr)
        raise SystemExit('matching-source stdlib acceptance failed; no launch')
    if sha(R_QUEUE)!=R_QUEUE_SHA:
        raise SystemExit('active R queue changed; no automatic repin')
    pinned_paths=json.loads(R_QUEUE.read_text())['pins']
    for path,expected in pinned_paths.items():
        if Path(path).is_relative_to(REPO) and sha(path)!=expected:
            raise SystemExit('existing R repository pin changed: '+path)
    for name in SOURCES.values():
        if str(REPO/name) in pinned_paths:
            raise SystemExit('new source unexpectedly overlaps packet R source pins')
    facts=dict(status='PREFLIGHT_PASS_NOT_STARTED',packet=packet,guard=guard,monitor_age_seconds=age,
               image=IMAGE,output=str(OUTPUT),name=NAME,stdlib_tests='PASS',
               stdlib_test_count=int(re.search(rb'Ran (\d+) tests',test.stderr).group(1)),
               canonical_manifest_changed=False,existing_batch_changed=False)
    if args.check:
        print(json.dumps(facts,sort_keys=True))
        return
    if not args.check_rfq_overlap and os.environ.get('PRIMUS_HMD_ETH_LIQUIDITY_20261111_APPROVED')!='approved':
        raise SystemExit('requires exact owner-approved ETH liquidity packet')
    recovery=None
    attempt='initial'
    name=NAME
    if args.resume_rfq_overlap_approved or args.check_rfq_overlap:
        if not args.check_rfq_overlap and os.environ.get('PRIMUS_HMD_RFQ_OVERLAP_R4_20261111_APPROVED')!='approved':
            raise SystemExit('requires exact one-use r4 owner approval')
        previous=json.loads((OUTPUT/'registration-sample-isolation-r3.json').read_text())
        launched=json.loads((OUTPUT/'launch-sample-isolation-r3.json').read_text())
        inspected=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',NAME+'-r3'],text=True,timeout=30))[0]
        result=json.loads((OUTPUT/'result.json').read_text())
        db=sqlite3.connect('file:'+str(OUTPUT/'ledger.sqlite')+'?mode=ro&immutable=1',uri=True)
        try:
            meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
            counts={t:db.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in ('requests','records','parts')}
            parts=list(db.execute('SELECT path,sha,bytes FROM parts ORDER BY path'))
            failed=db.execute('SELECT status,raw_path,sha,query,ts FROM requests WHERE id=1415').fetchone()
        finally:
            db.close()
        validate_r4_metadata(inspected,previous,launched,result,meta,counts,packet,
                             dt.datetime.now(dt.timezone.utc).timestamp())
        required_hashes={
            'source-sample-isolation-r3.zip':'02d4313262b08dbe53aba748c989209421ef95b54d86cf6b714ef0b8a037656a',
            'registration-sample-isolation-r3.json':'269749641e1813cd11877a53bccf340c6466635997becf75b7b3cd55b44aadc2',
            'launch-sample-isolation-r3.json':'5502281b01b1f77969d0fb75271475fa394f00e224f38bcf4c062b257051998a',
            'ledger.sqlite':R3_LEDGER_SHA,
            'result.json':'12a89a87571febc5c7244d191f8b8cd6f26cbe3cd2bce06d0691f2e3483f99fa',
            'progress.json':'12a89a87571febc5c7244d191f8b8cd6f26cbe3cd2bce06d0691f2e3483f99fa',
            'raw/'+R3_PAGE_SHA:R3_PAGE_SHA}
        if (any(sha(OUTPUT/p)!=h for p,h in required_hashes.items())
                or any((OUTPUT/n).exists() and (OUTPUT/n).stat().st_size for n in ('ledger.sqlite-wal','ledger.sqlite-shm'))
                or list((OUTPUT/'parquet').rglob('*.partial'))
                or previous['source_zip_sha256']!=required_hashes['source-sample-isolation-r3.zip']
                or failed[:3]!=('200','raw/'+R3_PAGE_SHA,R3_PAGE_SHA)
                or json.loads(failed[3])!={'path':'/api/v5/rfq/public-trades','params':{'endId':'567101343236902912','limit':'100'}}):
            raise SystemExit('exact retained r3 source/ledger/response identity changed')
        original_argv=json.loads((OUTPUT/'argv-sample-isolation-r3.json').read_text())
        if inspected['Config']['Cmd']!=original_argv[original_argv.index(IMAGE)+1:]:
            raise SystemExit('r3 frozen command differs from its launch receipt')
        for rel,expected,size in parts:
            path=(OUTPUT/rel).resolve()
            if not path.is_relative_to((OUTPUT/'parquet').resolve()) or path.stat().st_size!=size or sha(path)!=expected:
                raise SystemExit('accepted r3 part changed; no recovery')
        attempt='rfq-overlap-r4';name=NAME+'-r4'
        if any((OUTPUT/p).exists() for p in ('registration-'+attempt+'.json','source-'+attempt+'.zip','retained/rfq-r3')):
            raise SystemExit('one-use r4 already registered; no automatic retry')
        page=OUTPUT/'raw'/R3_PAGE_SHA
        recovery=dict(kind='OWNER_APPROVED_RFQ_BOUNDARY_OVERLAP_AND_BOUNDED_DRAIN',
            initial_container_id=inspected['Id'],initial_state=inspected['State'],
            original_registration_sha256=required_hashes['registration-sample-isolation-r3.json'],
            original_source_sha256=previous['source_zip_sha256'],ledger_before_sha256=R3_LEDGER_SHA,
            counts=counts,verified_parts=len(parts),parts_inventory=parts,
            retained_started=meta['started'],retained_network_charge=meta['network_charged'],
            rfq_history_before=meta['rfq_history'],original_requests=result['requests'],
            adopt_rfq_page=dict(request_id=1415,sha256=R3_PAGE_SHA,
                               received_ms=int(page.stat().st_mtime*1000),
                               received_time_basis='SAVED_RAW_FSYNC_FILE_MTIME_NOT_PUBLICATION'),
            active_R_queue_sha256=R_QUEUE_SHA,no_budget_reset=True,
            reason='Retain complete overlapping source page and anomaly; strictly older minimum only; drain fixed watermark')
        if args.check_rfq_overlap:
            print(json.dumps(dict(facts,status='R4_PREFLIGHT_PASS_NOT_STARTED',name=name,
                                  recovery=recovery),sort_keys=True))
            return
        logs=subprocess.check_output(['sudo','-n','docker','logs','--tail','80',NAME+'-r3'],stderr=subprocess.STDOUT,timeout=30)
        if b'provider RFQ older cursor not exclusive/advancing' not in logs:
            raise SystemExit('exact r3 source-boundary log required')
        os.umask(0o077)
        retained=OUTPUT/'retained/rfq-r3';retained.mkdir(parents=True,mode=0o700)
        with (retained/'container.log').open('xb') as handle:
            handle.write(logs);handle.flush();os.fsync(handle.fileno())
        for old in ('progress.json','result.json'):
            (OUTPUT/old).rename(retained/old)
    elif args.resume_pre_network_approved:
        previous=json.loads((OUTPUT/'registration.json').read_text())
        launched=json.loads((OUTPUT/'launch.json').read_text())
        inspected=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',NAME],text=True))[0]
        state=inspected['State']; host=inspected['HostConfig']
        if (inspected['Id']!=launched['container_id'] or state['Status']!='exited'
                or state['ExitCode']!=1 or state['OOMKilled'] or inspected['Image']!=IMAGE
                or host['NanoCpus']!=1000000000 or host['Memory']!=1073741824
                or host['MemorySwap']!=1073741824 or host['RestartPolicy']['Name']!='no'):
            raise SystemExit('exact clean pre-network initial failure proof required')
        logs=subprocess.check_output(['sudo','-n','docker','logs','--tail','30',NAME],stderr=subprocess.STDOUT)
        if b'liquidity.Stop: invalid RFQ leg identity/side' not in logs:
            raise SystemExit('not the known initial adoption failure')
        db=sqlite3.connect('file:'+str(OUTPUT/'ledger.sqlite')+'?mode=ro&immutable=1',uri=True)
        try:
            counts={t:db.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in ('requests','records','parts')}
            meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
        finally:
            db.close()
        if (any(counts.values()) or meta['network_charged']!=0 or meta['ws_connections']!=0
                or meta.get('probe_adopted') or previous['packet']!=packet
                or dt.datetime.now(dt.timezone.utc).timestamp()>=meta['started']+packet['history_seconds']
                or sha(OUTPUT/'source.zip')!=previous['source_zip_sha256']):
            raise SystemExit('cannot amend a consumed/different/expired packet')
        attempt='pre-network-r1'
        name=NAME+'-r1'
        recovery=dict(kind='EXACT_PRE_NETWORK_SOURCE_ID_CORRECTION',initial_container_id=inspected['Id'],
            initial_state=state,original_registration_sha256=sha(OUTPUT/'registration.json'),
            original_source_sha256=previous['source_zip_sha256'],counts=counts,
            retained_started=meta['started'],retained_network_charge=0,
            no_budget_reset=True,reason='Preserve native ETH-USD_UM option identifiers; no unit remap')
    elif args.resume_schema_approved:
        previous=json.loads((OUTPUT/'registration-pre-network-r1.json').read_text())
        launched=json.loads((OUTPUT/'launch-pre-network-r1.json').read_text())
        inspected=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',NAME+'-r1'],text=True))[0]
        state=inspected['State'];host=inspected['HostConfig']
        result=json.loads((OUTPUT/'result.json').read_text())
        db=sqlite3.connect('file:'+str(OUTPUT/'ledger.sqlite')+'?mode=ro&immutable=1',uri=True)
        try:
            meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
            counts={t:db.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in ('requests','records','parts')}
        finally:
            db.close()
        if (inspected['Id']!=launched['container_id'] or state['Status']!='exited'
                or state['ExitCode']!=1 or state['OOMKilled'] or inspected['Image']!=IMAGE
                or host['NanoCpus']!=1000000000 or host['Memory']!=1073741824
                or host['MemorySwap']!=1073741824 or host['RestartPolicy']['Name']!='no'
                or result.get('errors')!=['Stop: exact numeric Parquet readback mismatch']
                or result.get('requests')!={'rfq':1,'live':1} or counts!={'requests':2,'records':7853,'parts':0}
                or meta['network_charged']!=2104552 or meta['ws_connections']!=0
                or previous['packet']!=packet or not meta.get('probe_adopted')
                or dt.datetime.now(dt.timezone.utc).timestamp()>=meta['started']+packet['history_seconds']
                or sha(OUTPUT/'source-pre-network-r1.zip')!=previous['source_zip_sha256']):
            raise SystemExit('exact retained r1 accounting/schema failure required; never reset')
        attempt='schema-r2'
        name=NAME+'-r2'
        partial=OUTPUT/'parquet/dataset=nitro_sample_book_l5/date=2026-11-01/part-2328-6257.parquet.partial'
        if not partial.is_file() or partial.stat().st_size!=235259:
            raise SystemExit('exact failed partial required')
        recovery=dict(kind='EXACT_PARQUET_CHILD_NAME_CORRECTION',initial_container_id=inspected['Id'],
            initial_state=state,original_registration_sha256=sha(OUTPUT/'registration-pre-network-r1.json'),
            original_source_sha256=previous['source_zip_sha256'],counts=counts,
            retained_started=meta['started'],retained_network_charge=meta['network_charged'],
            partial_sha256=sha(partial),partial_relative=str(partial.relative_to(OUTPUT)),
            no_budget_reset=True,reason='Use compliant nested child element; keep exact numeric equality gate')
        retained=OUTPUT/'retained/schema-r1'
        retained.mkdir(parents=True)
        # Same-volume retain/rename, not delete/rewrite/trust an unaccepted part.
        partial.rename(retained/partial.name)
        for old in ('progress.json','result.json'):
            (OUTPUT/old).rename(retained/old)
    elif args.resume_sample_isolation_approved:
        previous=json.loads((OUTPUT/'registration-schema-r2.json').read_text())
        launched=json.loads((OUTPUT/'launch-schema-r2.json').read_text())
        inspected=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',NAME+'-r2'],text=True))[0]
        state=inspected['State'];host=inspected['HostConfig']
        result=json.loads((OUTPUT/'result.json').read_text())
        db=sqlite3.connect('file:'+str(OUTPUT/'ledger.sqlite')+'?mode=ro&immutable=1',uri=True)
        try:
            meta={k:json.loads(v) for k,v in db.execute('SELECT k,v FROM meta')}
            counts={t:db.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in ('requests','records','parts')}
            parts=list(db.execute('SELECT path,sha,bytes FROM parts'))
        finally:
            db.close()
        if (inspected['Id']!=launched['container_id'] or state['Status']!='exited'
                or state['ExitCode']!=1 or state['OOMKilled'] or inspected['Image']!=IMAGE
                or host['NanoCpus']!=1000000000 or host['Memory']!=1073741824
                or host['MemorySwap']!=1073741824 or host['RestartPolicy']['Name']!='no'
                or result.get('errors')!=['free_sample: Stop: sample snapshot levels out of order/duplicate','Stop: cooperative stop requested']
                or counts!={'requests':15,'records':44609,'parts':12}
                or meta['network_charged']!=4361276 or meta['ws_connections']!=1
                or previous['packet']!=packet or meta.get('free_sample_adopted')
                or dt.datetime.now(dt.timezone.utc).timestamp()>=meta['started']+packet['history_seconds']
                or sha(OUTPUT/'source-schema-r2.zip')!=previous['source_zip_sha256']
                or list((OUTPUT/'parquet').rglob('*.partial'))):
            raise SystemExit('exact settled r2 qualification/accounting proof required')
        for rel,expected,size in parts:
            path=OUTPUT/rel
            if not path.is_relative_to(OUTPUT/'parquet') or path.stat().st_size!=size or sha(path)!=expected:
                raise SystemExit('accepted r2 part changed; do not continue')
        attempt='sample-isolation-r3'
        name=NAME+'-r3'
        recovery=dict(kind='ISOLATE_OPTIONAL_PROVIDER_SAMPLE_QUALIFICATION',initial_container_id=inspected['Id'],
            initial_state=state,original_registration_sha256=sha(OUTPUT/'registration-schema-r2.json'),
            original_source_sha256=previous['source_zip_sha256'],counts=counts,verified_parts=len(parts),
            retained_started=meta['started'],retained_network_charge=meta['network_charged'],
            no_budget_reset=True,reason='Ambiguous duplicate snapshot timestamp group blocks Tardis sample replay only; preserve OKX feeds')
        retained=OUTPUT/'retained/sample-r2'
        retained.mkdir(parents=True)
        for old in ('progress.json','result.json'):
            (OUTPUT/old).rename(retained/old)
    os.umask(0o077)
    OUTPUT.mkdir(parents=True,exist_ok=recovery is not None)
    LOGS.mkdir(parents=True,exist_ok=recovery is not None)
    hashes={}
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:
        for target,source in SOURCES.items():
            raw=(REPO/source).read_bytes()
            hashes[source]=hashlib.sha256(raw).hexdigest()
            z.writestr(target,raw)
    source=buf.getvalue()
    registration=dict(facts,packet=packet,created_at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),
          source_sha256=hashes,source_zip_sha256=hashlib.sha256(source).hexdigest(),
          runner_sha256=sha(__file__),packet_sha256=sha(REPO/'configs/liquidity_pilot/eth_20261111.packet.json'),
          tests_sha256=sha(REPO/'tests/liquidity_pilot/test_liquidity.py'),
          git_head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),dirty_source=True,
          volume_st_dev=OUTPUT.stat().st_dev,
          volume_identity=json.loads(Path('/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json').read_text()),
          probe_report_sha256=sha(PROBE/'rfq-extension-report.json'),
          probe_catalog_report_sha256=sha(PROBE/'report.json'),
          heartbeat=str(OUTPUT/'progress.json'),live_capture_finite=True,
          production_registry_changed=False,logs=str(LOGS),raw_deleted=0,recovery=recovery)
    source_name='source.zip' if recovery is None else 'source-'+attempt+'.zip'
    registration_name='registration.json' if recovery is None else 'registration-'+attempt+'.json'
    test_name='stdlib-test.log' if recovery is None else 'stdlib-test-'+attempt+'.log'
    # Exclusive registrations make a mistaken second command fail closed.
    for path,raw in [(OUTPUT/source_name,source),
                     (OUTPUT/registration_name,json.dumps(registration,sort_keys=True,indent=2).encode()),
                     (OUTPUT/test_name,test.stdout+test.stderr)]:
        with path.open('xb') as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
    bootstrap=("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
       "p=Path('/output/"+source_name+"');b=p.read_bytes();"
       "assert hashlib.sha256(b).hexdigest()=="+repr(registration['source_zip_sha256'])+";"
       "z=zipfile.ZipFile(p);z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
       "runpy.run_path('/tmp/source/worker.py',run_name='__main__')")
    argv=['sudo','-n','docker','run','-d','--pull','never','--name',name,'--restart','no',
          '--read-only','--cap-drop','ALL','--security-opt','no-new-privileges',
          '--cpus','1','--memory','1g','--memory-swap','1g','--pids-limit','128',
          '--ulimit','nofile=128:128','--user','1000:1000',
          '--tmpfs','/tmp:rw,nosuid,noexec,size=64m',
          '--log-driver','local','--log-opt','max-size=8m','--log-opt','max-file=2',
          '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
          '-e','HMD_LIQUIDITY_ATTEMPT='+attempt,
          '--mount',f'type=bind,src={OUTPUT},dst=/output',
          '--mount',f'type=bind,src={LOGS},dst=/log',
          '--mount',f'type=bind,src={PROBE},dst=/probe,readonly',
          '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
          '--mount','type=bind,src=/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json,dst=/volume-identity.json,readonly',
          '--entrypoint','python',IMAGE,'-I','-B','-c',bootstrap]
    with (OUTPUT/('argv.json' if recovery is None else 'argv-'+attempt+'.json')).open('x') as handle:
        json.dump(argv,handle,indent=2)
    run=subprocess.run(argv,capture_output=True,text=True,timeout=30)
    with (OUTPUT/('launch.json' if recovery is None else 'launch-'+attempt+'.json')).open('x') as handle:
        json.dump(dict(exit_code=run.returncode,container_id=run.stdout.strip(),stderr=run.stderr[:3000]),handle)
    if run.returncode:
        raise SystemExit('launch failed; registration retained; never automatically retry')
    print(json.dumps(dict(status='STARTED_NOT_COMPLETE',container_id=run.stdout.strip(),name=name,
                         progress=str(OUTPUT/'progress.json'),logs=str(LOGS),history_hours=8,live_hours=24)))


if __name__=='__main__':
    main()
