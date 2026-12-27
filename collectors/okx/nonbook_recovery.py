"""Read-only T1 recovery review. No launcher, GET, ledger writes or grant.

The failed capture needs a separate owner-approved single retry. A valid
review is evidence for that decision, never permission to execute it.
"""
from contextlib import closing
import hashlib
import csv
import json
import math
from pathlib import Path
import sqlite3
import zipfile

from .client import decode_envelope
from .catalog import strict_json
from .history_ingest import encoded
from .nonbook_archive import verify_completed
from .nonbook_t1 import INVENTORY, require
from .nonbook_t1_capture import PROFILES, compare_overlap, crosscheck_params
from .nonbook_transport import CEILINGS

PINS={
 'registration.json':'763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf',
 'pilot-result.json':'f624b5ead26d6442fec95a62be535728e5ebc87471b38d25583600edfc37e890',
 'capture-registration.json':'4a0f4a39d75bb14bc507f3ae9e181355e807083fae6746f0ba70a2d6ee15c058',
 'capture-failure.json':'fd0989ed304a22ab0f9788d818682f4dbd31179a8e43fd7089ab1b6390b1b384',
 'capture-checkpoint.json':'ec4b045297957525df920cd646adf6b68e889b0b7b9bb8986add0313c51cae66'}
MIB=1024**2


def decode_receipt(raw):
    # Validate duplicate/nonfinite JSON without changing the original Python
    # float representation used to hash the transport deadline/rate binding.
    strict_json(raw)
    return json.loads(raw)


def sample_membership(path, item, sample, *, guard, charge, expanded_cap=8*MIB):
    """Bounded lookup only; CRC proof comes from the already-hashed full inspection."""
    require(type(expanded_cap) is int and 0<expanded_cap<=8*MIB,'RECOVERY_SAMPLE_CAP')
    profile=PROFILES[item['module']];used=0;rows=0
    with zipfile.ZipFile(path) as archive:
        require(1<=len(archive.infolist())<=4096,'RECOVERY_SAMPLE_MEMBER_CAP')
        for info in archive.infolist():
            with archive.open(info) as stream:
                def lines():
                    nonlocal used
                    first=True
                    while True:
                        line=stream.readline(65537)
                        if not line:return
                        used+=len(line);charge(len(line))
                        require(len(line)<=65536 and used<=expanded_cap,'RECOVERY_SAMPLE_EXPANSION_CAP')
                        yield line.decode('utf-8-sig' if first else 'utf-8');first=False
                reader=csv.reader(lines(),strict=True)
                require(tuple(next(reader,()))==profile.header,'RECOVERY_SAMPLE_HEADER')
                for row in reader:
                    require(len(row)==len(profile.header),'RECOVERY_SAMPLE_ROW_WIDTH')
                    rows+=1;require(rows<=200000,'RECOVERY_SAMPLE_ROW_CAP')
                    if rows%256==0:guard()
                    if dict(zip(profile.header,row))==sample:
                        return dict(verified=True,expanded_bytes=used,rows_scanned=rows,
                            basis='EXACT_ROW_IN_HASHED_CRC_INSPECTED_ARCHIVE')
    require(False,'RECOVERY_SAMPLE_NOT_IN_ARCHIVE')


def remaining_budget(limits, failure, network, *, deadline_epoch, now, settled_cpu=220):
    """Pure arithmetic; never renew an absolute deadline or refund charges."""
    require(type(now) in (int,float) and math.isfinite(now) and now>0
        and type(deadline_epoch) in (int,float) and math.isfinite(deadline_epoch), 'RECOVERY_CLOCK')
    cpu=failure.get('total_cpu_seconds_charged')
    require(type(cpu) in (int,float) and math.isfinite(cpu) and 0<=cpu<=5000
        and type(settled_cpu) is int and math.ceil(cpu)<=settled_cpu<=5000,'RECOVERY_CPU_DEBIT')
    expected=dict(CEILINGS,cpu_seconds=5000,wall_seconds=5400,cpu_count=2,
        memory_bytes=2*1024**3,output_bytes=12*1024**3,interval_seconds=1.01)
    require(isinstance(limits,dict) and set(limits)==set(expected) and all(
        type(limits[k]) is type(v) and limits[k]==v for k,v in expected.items()),'RECOVERY_ORIGINAL_LIMITS')
    values={k:network.get(k) for k in ('attempts','charged_bytes','crosscheck_attempts')}
    require(all(type(v) is int and v>=0 for v in values.values())
        and values['attempts']<=600 and values['charged_bytes']<=2*1024**3
        and values['crosscheck_attempts']<=24,'RECOVERY_NETWORK_ACCOUNTING')
    return dict(cpu_seconds_charged=settled_cpu,cpu_seconds_remaining=5000-settled_cpu,
        http_attempts_charged=values['attempts'],http_attempts_remaining=600-values['attempts'],
        response_bytes_charged=values['charged_bytes'],response_bytes_remaining=2*1024**3-values['charged_bytes'],
        rest_crosschecks_remaining=24-values['crosscheck_attempts'],deadline_epoch=deadline_epoch,
        wall_seconds_remaining=max(0,deadline_epoch-now),deadline_expired=now>=deadline_epoch,
        budgets_reset=False,execution_approved=False)


def expected_capture_cmd(zip_sha):
    bootstrap=("import hashlib,sys,zipfile,runpy;from pathlib import Path;p=Path('/output/capture-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={zip_sha!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');runpy.run_path('/tmp/source/tools/nonbook_t1_capture_worker.py',run_name='__main__')")
    return ['-I','-B','-c',bootstrap]


def check_terminal(observed, *, image, zip_sha):
    expected=dict(container_id='46b3e755491111362a26cd71c1ca101bf5c4af79cf988a2c9a6bd919a25cd918',
        running=False,exit_code=1,oom_killed=False,restart='no',image=image,
        cpu_nanos=2000000000,memory=2147483648,memory_swap=2147483648,pids=128,
        user='1000:1000',readonly_rootfs=True,cap_drop=['ALL'],security_opt=['no-new-privileges'],
        entrypoint=['python'],cmd_sha256=hashlib.sha256(encoded(expected_capture_cmd(zip_sha))).hexdigest())
    require(isinstance(observed,dict) and set(observed)==set(expected)
        and all(type(observed[k]) is type(v) and observed[k]==v for k,v in expected.items()),
        'RECOVERY_EXACT_TERMINAL_CONTAINER_REQUIRED')


def review(root, observation, *, now, clock_domain, guard, read_cap=128*MIB,
           new_numeric_relative='numeric-recovery-v1'):
    """Hash and audit exact existing inputs only. No writer lock/SQLite DDL.

    JSON proof files absent from the terminal checkpoint are explicitly marked
    NEWLY_REVIEWED, not silently treated as previously sealed commit receipts.
    Actual archive-sample membership is a separate qualification requirement.
    """
    root=Path(root).absolute()
    require(new_numeric_relative in {'numeric-recovery-v1','numeric-recovery-v2'},'RECOVERY_OUTPUT_GENERATION')
    require(root.resolve()==root and not root.is_symlink(),'RECOVERY_ROOT_SYMLINK')
    require(type(read_cap) is int and 0<read_cap<=128*MIB,'RECOVERY_READ_CAP')
    read_bytes=0
    def charge(n):
        nonlocal read_bytes
        read_bytes+=n;require(read_bytes<=read_cap,'RECOVERY_READ_CAP');guard()
    def source(relative):
        p=root/relative
        require(not Path(relative).is_absolute() and '..' not in Path(relative).parts
            and p.resolve()==p and p.is_file(),'RECOVERY_INPUT_PATH')
        return p
    def digest(relative):
        p=source(relative);before=p.stat()
        require(before.st_size<=read_cap-read_bytes,'RECOVERY_READ_CAP')
        h=hashlib.sha256()
        with p.open('rb') as f:
            for block in iter(lambda:f.read(MIB),b''):
                charge(len(block));h.update(block)
        after=p.stat()
        require(all(getattr(before,k)==getattr(after,k) for k in
            ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns')),'RECOVERY_INPUT_CHANGED')
        return h.hexdigest()
    def read(relative, pin=None):
        p=source(relative);require(p.stat().st_size<=4*MIB,'RECOVERY_JSON_CAP')
        with p.open('rb') as stream:raw=stream.read(4*MIB+1)
        charge(len(raw));require(len(raw)<=4*MIB,'RECOVERY_JSON_CAP')
        require(pin is None or hashlib.sha256(raw).hexdigest()==pin,'RECOVERY_RECEIPT_PIN')
        return decode_receipt(raw)
    guard();docs={name:read(name,pin) for name,pin in PINS.items()}
    registration=docs['registration.json'];capture=docs['capture-registration.json']
    checkpoint=docs['capture-checkpoint.json'];failure=docs['capture-failure.json']
    require(isinstance(clock_domain,str) and clock_domain==registration['clock_domain'],
            'RECOVERY_MONOTONIC_CLOCK_DOMAIN_CHANGED')
    require(digest('source.zip')==registration['source_zip_sha256']
        and digest('capture-source.zip')==capture['source_zip_sha256'],'RECOVERY_FROZEN_SOURCE_PIN')
    require(capture['original_registration_sha256']==PINS['registration.json']
        and capture['pilot_result_sha256']==PINS['pilot-result.json']
        and capture['deadline_epoch']==registration['deadline_epoch']
        and capture['tasks']==registration['tasks'] and capture['limits']==registration['limits'],
        'RECOVERY_PACKET_BINDING')
    check_terminal(observation,image=registration['image'],zip_sha=capture['source_zip_sha256'])
    require(failure['status']=='STOPPED_RETAINED_NO_AUTOMATIC_RETRY'
        and failure['consumer_released'] is False and failure['raw_deleted']==0
        and failure['completed_files']==5 and checkpoint['status']=='PRIVATE_FILES_COMMITTED'
        and len(checkpoint['files'])==5 and checkpoint['original_deadline_epoch']==registration['deadline_epoch'],
        'RECOVERY_FAILED_PREFIX')
    pilot=registration['pilot_file_keys'];tasks={t['logical_file_key']:t for t in registration['tasks']}
    require(len(pilot)==8 and len(tasks)==248 and [r['logical_file_key'] for r in checkpoint['files']]==pilot[:5],
            'RECOVERY_EXACT_PILOT_PREFIX')
    ledger=source('download/downloads.sqlite')
    require(not any((root/'download'/('downloads.sqlite'+suffix)).exists() for suffix in ('-wal','-journal')),
            'RECOVERY_JOURNAL_NOT_QUIESCENT')
    charge(ledger.stat().st_size)
    with closing(sqlite3.connect(ledger.as_uri()+'?mode=ro',uri=True,timeout=0)) as db:
        db.row_factory=sqlite3.Row;db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
        expected_binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=PINS['registration.json'],
            inventory=INVENTORY,tasks=tasks,limits=dict(CEILINGS,interval_seconds=1.01),
            deadline=registration['deadline_epoch'],clock_domain=registration['clock_domain']))).hexdigest()
        require([r[0] for r in db.execute('SELECT binding FROM meta')]==[expected_binding],'RECOVERY_NETWORK_BINDING')
        saved={r['k']:dict(r) for r in db.execute('SELECT * FROM tasks')}
        require(set(saved)==set(tasks) and all(saved[k]['spec']==encoded(t).decode() for k,t in tasks.items()),
                'RECOVERY_NETWORK_TASK_DRIFT')
        require(all(r['state']==('CAPTURED' if k in pilot else 'PENDING') for k,r in saved.items()),
                'RECOVERY_UNCLEAN_OR_EXPANDED_DOWNLOAD_STATE')
        attempts={r['id']:dict(r) for r in db.execute('SELECT * FROM attempts')}
        require(len(attempts)==14,'RECOVERY_UNEXPECTED_HTTP_ACCOUNTING')
        archive_attempts=[r for r in attempts.values() if r['purpose']=='archive']
        require(len(archive_attempts)==8 and {r['k'] for r in archive_attempts}==set(pilot)
            and all(r['id']==saved[r['k']]['attempt'] and r['status']=='RECEIVED_EOF'
                and r['actual']==r['reserved']==saved[r['k']]['raw_bytes'] for r in archive_attempts),
            'RECOVERY_ARCHIVE_CHARGES_CHANGED')
        external_attempts=[r for r in attempts.values() if r['purpose']=='rest_crosscheck']
        require(len(external_attempts)==6 and all(r['k'] is None and r['status']=='RESERVED'
            and r['actual'] is None and r['reserved']==2*MIB+1 for r in external_attempts),
            'RECOVERY_CROSSCHECK_CHARGES_CHANGED')
        network=dict(attempts=len(attempts),charged_bytes=sum(r['reserved'] for r in attempts.values()),
            crosscheck_attempts=sum(r['purpose']=='rest_crosscheck' for r in attempts.values()))
    original_pilot={r['logical_file_key']:r for r in docs['pilot-result.json']['reports']}
    inspected={}
    for key in pilot:
        doc=read(f'inspect-{key}.json',original_pilot[key]['report_sha256'])
        raw_name='download/blobs/'+saved[key]['raw_sha']+'.zip'
        require(digest(raw_name)==saved[key]['raw_sha']==doc['raw_sha256']
            and source(raw_name).stat().st_size==saved[key]['raw_bytes']
            and doc['all_member_crc_eof_checked'] is True
            and all(tuple(m['header'])==PROFILES[tasks[key]['module']].header for m in doc['members']),
            'RECOVERY_PILOT_RAW_OR_HEADER_CHANGED')
        inspected[key]=doc
    reusable=[]
    for ref in checkpoint['files']:
        key=ref['logical_file_key'];folder=root/'numeric'/key
        report=read(f'numeric/{key}/candidate.json',ref['report_sha256'])
        require(report['source']['logical_file_key']==key and report['raw_sha256']==saved[key]['raw_sha']
            and report['source']==dict({k:tasks[key][k] for k in ('logical_file_key','filename','module','inst_type','scope','bucket_ms')},
                                      content_sha256=saved[key]['raw_sha']), 'RECOVERY_COMPLETE_SOURCE_BINDING')
        for part in report['parts']:source(f'numeric/{key}/'+part['path'])
        charge(saved[key]['raw_bytes']+report['private_ledger_bytes']+sum(p['bytes'] for p in report['parts']))
        verified=verify_completed(folder,root/'download/blobs'/(report['raw_sha256']+'.zip'),
            expected_report_sha256=ref['report_sha256'],guard=guard,read_cap=read_cap)
        require(ref['rows']==verified['selected_rows'] and ref['parts']==len(verified['parts'])
            and ref['duplicates']==verified['same_value_duplicate_rows']
            and ref['conflicting_revisions']==verified['conflicting_revision_rows']==0,'RECOVERY_COMPLETE_COUNTS')
        reusable.append(dict(ref,candidate_relative=f'numeric/{key}'))
    reviewed_overlaps=[]
    for key in pilot[:6]:
        doc=read(f'overlap-{key}.json');sample=doc['actual_archive_sample']
        path,params=crosscheck_params(tasks[key],sample);ident=doc['attempt_id']
        require(type(ident) is int and ident in attempts and attempts[ident]['purpose']=='rest_crosscheck'
            and doc['request']==dict(path=path,params=params)
            and doc['response_charge_is_conservative'] is True
            and doc['charged_body_ceiling']==attempts[ident]['reserved'],'RECOVERY_OVERLAP_REQUEST_OR_CHARGE')
        raw_name=f'crosscheck-{ident:04d}.json';body=source(raw_name)
        require(body.stat().st_size==doc['response_bytes']<=doc['charged_body_ceiling']-1
            and body.stat().st_size<=2*MIB and digest(raw_name)==doc['response_sha256'],
            'RECOVERY_OVERLAP_RESPONSE_PIN')
        charge(body.stat().st_size);expected=compare_overlap(tasks[key],sample,decode_envelope(body.read_bytes()))
        require(set(doc)==set(expected)|{'request','response_sha256','response_bytes','charged_body_ceiling',
            'response_charge_is_conservative','attempt_id'} and
            encoded({k:doc[k] for k in expected})==encoded(expected),'RECOVERY_OVERLAP_NATIVE_VALUES')
        in_initial_sample=any(dict(zip(m['header'],v))==sample for m in inspected[key]['members'] for v in m['samples'])
        membership=(dict(verified=True,expanded_bytes=0,rows_scanned=0,
            basis='TRUSTED_CRC_COMPLETE_INSPECTION_SAMPLES') if in_initial_sample else
            sample_membership(source('download/blobs/'+saved[key]['raw_sha']+'.zip'),tasks[key],sample,
                guard=guard,charge=charge))
        reviewed_overlaps.append(dict(logical_file_key=key,proof_sha256=digest(f'overlap-{key}.json'),
            response_sha256=doc['response_sha256'],attempt_id=ident,
            review_basis='NEWLY_REVIEWED_NOT_PREVIOUSLY_SEALED_BY_TERMINAL_CHECKPOINT',
            sample_membership_verified=membership['verified'],membership=membership))
    failed=root/'numeric'/pilot[5]
    require(failed.is_dir() and not (failed/'candidate.json').exists(),'RECOVERY_NO_PARTIAL_FILE_ADOPTION')
    require(not (root/new_numeric_relative).exists() and not (root/new_numeric_relative).is_symlink(),
            'RECOVERY_NEW_OUTPUT_REQUIRED')
    budget=remaining_budget(registration['limits'],failure,network,deadline_epoch=registration['deadline_epoch'],now=now)
    return dict(status='OFFLINE_RECOVERY_REVIEW_NOT_EXECUTION_AUTHORITY',**budget,
        approved_to_retry=False,ready_for_runtime=False,reusable_candidates=reusable,
        reviewed_overlaps=reviewed_overlaps,
        needs_archive_membership_checks=[r['logical_file_key'] for r in reviewed_overlaps if not r['sample_membership_verified']],
        redo_file_key=pilot[5],new_numeric_relative=new_numeric_relative,
        failed_partial_action='RETAIN_UNACCEPTED_DO_NOT_RENAME_OR_OVERWRITE',
        original_receipt_pins=dict(PINS),observed_ledger_sha256=digest('download/downloads.sqlite'),
        charged_review_read_bytes=read_bytes,consumer_released=False,raw_deleted=0,
        network_requests=0,runtime_writes=0,remaining240_gate='ALL_EIGHT_SCHEMA_UNITS_EOF_REST_AND_NO_CONFLICTS')
