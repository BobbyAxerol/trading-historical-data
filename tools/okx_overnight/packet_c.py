"""Exact owner-approved packet C authority; inert until a finite caller opts in."""
import hashlib
import json
import math
from pathlib import Path
import sqlite3

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require, INVENTORY
from collectors.okx.nonbook_transport import CEILINGS
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import authority as old, n02_b2_handoff as b2
from tools.okx_overnight.n01 import PINS

GIB=1024**3
MIB=1024**2
DEADLINE=1794618000  #08:00VN14Nov2026
LATEST_A1=DEADLINE-10800
PROPOSAL='OKX_B2_CLOSEOUT_AND_ACCEPTANCE_RECOVERY_20261113.md'
PROPOSAL_SHA='3169224267c4d7fbe86a68027e6df3f9a074ada428e2322f0ca67a72db0d0737'
APPROVAL='PRIMUS_HMD_OKX_PACKET_C_20261113_APPROVED'
RUN=old.RUNTIME/'state/okx_historical/phase_n_overnight/20261113-B2-closeout-v1'
BULK=old.RUNTIME/'state/okx_historical/phase_h06_acceptance/20261113-A1-B2-v1'
V04=old.RUNTIME/'state/okx_historical/phase_venue_compat/20261113-C-V04-v1'
VENUE=old.RUNTIME/'state/okx_historical/phase_venue_compat/20261113-v03r1-v1'
CAPTURE=old.RUN
MANIFEST='4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8'
IDENTITY_SHA='66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc'
BOOT='256e89c6-ea8a-4619-bcf8-52181dd05cd5'
FAILURE='f7c01e5ad3d3c96c8492d2ca1007fb327669467f056636e70c292dd24a34836f'
CHECKPOINT='41c6507ebc6a62571b06dac6bd97679b85d37072ca6e352bfba38bb21f4435a7'
PILOT='3cc1d0e6e6d2dc49f9b666881d77ba3c34e505fb3663a6946b90c2a2bee3f30e'
V_CID='b750268e61dd93fe62ac8af2c3746f354ad3e2a1e51136071a5448e97a8dafa0'
V_PINS={'registration.json':'8138786634ffae5b047c20f73ceef862a87b1e9b84b9c5826187a5bd0878baec',
    'coverage.json':'23efaddad77c17b729f51994e1007812645da1fe571469bb1c28a0ceb2dbaef7',
    'result.json':'fd428992c65ad43c0b3773259ada57f8a8e8741b476c8a78961ddc623d9bf572',
    'source.zip':'36c60f6c08d13c1c62063504418c9397700d8f4ffbeaec48ad3a4bdaf8049f33'}
CAPS={
 'F0':dict(cpus=1,memory=GIB,wall=600,cpu=120,read=64*MIB,temp=0,output=64*MIB),
 'A1':dict(cpus=2,memory=4*GIB,wall=10800,cpu=15000,read=256*GIB,temp=64*GIB,output=24*GIB),
 'V04':dict(cpus=1,memory=2*GIB,wall=1200,cpu=600,read=8*GIB,temp=GIB,output=256*MIB)}


def digest(value):return hashlib.sha256(encoded(value)).hexdigest()


def bounded(path,pin=None,maximum=4*MIB):
    p=Path(path);require(p.resolve()==p and p.is_file() and p.stat().st_size<=maximum,'C_BOUNDED_PHYSICAL_METADATA')
    raw=p.read_bytes();require(pin is None or hashlib.sha256(raw).hexdigest()==pin,'C_METADATA_PIN:'+p.name)
    return json.loads(raw)


def activation(now,*,boot,identity,device):
    require(type(now) in (int,float) and math.isfinite(now) and 1794580000<now<LATEST_A1,'C_NEW_WINDOW_ADMISSION')
    require(boot==BOOT and identity==IDENTITY_SHA and type(device) is int and device>0,'C_EXACT_APPROVED_VOLUME_BOOT')
    return dict(schema='hmd-okx-packet-c-v1',owner_reply='DUyệt nhé',proposal_sha256=PROPOSAL_SHA,
        activated_epoch=now,hard_deadline=DEADLINE,identity_sha256=identity,clock_domain=boot,
        output_device=device,manifest_sha256=MANIFEST,network_requests=0,raw_deleted=0,
        consumer_released=False,old_budgets_reset=False,max_starts_per_stage=1)


def validate_activation(doc,*,now):
    require(doc==activation(doc['activated_epoch'],boot=doc['clock_domain'],
        identity=doc['identity_sha256'],device=doc['output_device'])
        and doc['activated_epoch']<=now<DEADLINE-60,'C_FIXED_AUTHORITY_WINDOW')


def validate_registration(reg,phase,activation_doc,ready,*,now):
    validate_activation(activation_doc,now=now)
    require(reg['attempt']=='a1' and reg['prior_attempts']==[] and reg['phase']=='N02'
        and reg['caps']==old.CAPS['N02'] and reg['packet']=='C'
        and reg['activation_sha256']==digest(activation_doc)
        and reg['phase_activation_sha256']==digest(phase)
        and phase['packet']=='C' and phase['phase_started_epoch']==reg['phase_started_epoch']
        and phase['predecessor_readiness_sha256']==digest(ready)
        and reg['readiness']==ready and reg['manifest_sha256']==MANIFEST
        and reg['phase_started_epoch']>=ready['observed']['finished_epoch']
        and reg['phase_started_epoch']<=LATEST_A1
        and reg['budget_started_epoch']==phase['budget_started_epoch']
        and activation_doc['activated_epoch']<=reg['budget_started_epoch']<=reg['phase_started_epoch']
        and reg['deadline_epoch']==phase['deadline_epoch']==a1_deadline(reg)
        and reg['phase_started_epoch']<=now<reg['deadline_epoch']-60
        and reg['cpu_seconds_debit']>=430 and reg['cpu_seconds_debit']<14940
        and reg['read_bytes_debit']>=1024*MIB+55106497
        and reg['metadata_output_bytes_debit']>=128*MIB,'C_ONE_A1_CLOCK_COSTS_AND_CLOSEOUT')


def a1_deadline(reg):
    """Prep/fixtures consume the SAME three-hour clock, never renewed at launch."""
    return min(reg['budget_started_epoch']+10800,DEADLINE)


def review_capture(root,capture,actual,*,guard,charge):
    """Validate ONLY exact retained metadata; never relabel original exit1."""
    root,capture=Path(root),Path(capture)
    reg=bounded(capture/'n01-b2-registration.json',b2.REG_SHA)
    failure=bounded(capture/'n01-b2-failure.json',FAILURE)
    require(sha(capture/'n01-b2-source.zip')==b2.SOURCE_SHA
        and sha(capture/'n01-b2-amendment.json')==b2.AMEND_SHA
        and sha(capture/'n01-b2-pilot.json')==PILOT,'C_RETAIN_B2_SOURCE_AMENDMENT_PILOT')
    from tools.run_okx_nonbook_t1_20261112 import IMAGE
    launch=bounded(capture/'n01-b2-container.json')
    try:b2.terminal(actual,reg,launch,image=IMAGE)
    except Exception as exc:
        require(type(exc).__name__=='QualificationError' and str(exc)=='N02_B2_ACTUAL_CLEAN_EXIT_REQUIRED',
            'C_ONLY_EXACT_NONZERO_B2_EXCEPTION')
    else:require(False,'C_B2_MUST_RETAIN_ORIGINAL_NONZERO_EXIT')
    require(actual['State']['ExitCode']==1 and failure['error_type']=='TypeError'
        and failure['completed_files']==248 and failure['reason']=='B1_CAPTURE_FAILURE'
        and failure['no_automatic_retry'] is True and not (capture/'n01-b2-result.json').exists(),
        'C_EXACT_TYPEERROR248_ONLY')
    from tools.okx_overnight.n01 import docker_epoch
    start,finish=map(docker_epoch,(actual['State']['StartedAt'],actual['State']['FinishedAt']))
    require(reg['amendment']['activation_epoch']<=start<=finish<=reg['amendment']['deadline_epoch']
        and finish-start<=14400,'C_ORIGINAL_B2_LIFETIME_RETAINED')
    original=bounded(root/'registration.json',PINS['registration.json'])
    cp=bounded(root/'n01-b2-checkpoint.json',CHECKPOINT)
    order=original['pilot_file_keys']+[t['logical_file_key'] for t in original['tasks']
        if t['logical_file_key'] not in original['pilot_file_keys']]
    require(cp['generation']=='n01-b2' and cp['status']=='PRIVATE_FILES_COMMITTED'
        and len(cp['files'])==len(set(order))==248 and [v['logical_file_key'] for v in cp['files']]==order,
        'C_EXACT_ORDERED248')
    for i,ref in enumerate(cp['files']):
        guard();relative=Path(ref['candidate_relative']);require(not relative.is_absolute()
            and '..' not in relative.parts and ref['reused'] is (i<183),'C_RETAINED_NAMESPACE')
        p=root/relative/'candidate.json';charge(p.stat().st_size)
        report=bounded(p,ref['report_sha256'])
        require(ref['rows']==report['selected_rows']==sum(v['rows'] for v in report['parts'])
            and ref['parts']==len(report['parts']) and ref['conflicting_revisions']==report['conflicting_revision_rows']==0
            and report['all_source_rows_validated'] is True and report['raw_deleted']==0
            and report['consumer_released'] is False,'C_METADATA_COUNTS_NOT_PAYLOAD_ACCEPTANCE')
    original_binding=digest(dict(schema='t1-download-journal-v1',packet=PINS['registration.json'],inventory=INVENTORY,
        tasks={t['logical_file_key']:t for t in original['tasks']},limits=dict(CEILINGS,interval_seconds=1.01),
        deadline=original['deadline_epoch'],clock_domain=original['clock_domain']))
    journal=root/'download/downloads.sqlite';charge(journal.stat().st_size)
    require(not any(Path(str(journal)+suffix).exists() for suffix in ('-journal','-wal')),
        'C_SETTLED_READONLY_DOWNLOAD_JOURNAL')
    db=sqlite3.connect(journal.as_uri()+'?mode=ro&immutable=1',uri=True)
    try:
        require(db.execute('SELECT binding FROM meta').fetchall()==[(original_binding,)],'C_ORIGINAL_NETWORK_BINDING')
        rows=db.execute('SELECT k,spec,state FROM tasks').fetchall()
        require(len(rows)==248 and all(s=='CAPTURED' for _,_,s in rows)
            and {k:s for k,s,_ in rows}=={t['logical_file_key']:encoded(t).decode() for t in original['tasks']},
            'C_ALL248_CAPTURED')
        attempts,reserved=db.execute('SELECT count(*),sum(reserved) FROM attempts').fetchone()
        require(attempts==cp['http_attempts'] and reserved==cp['response_charged_bytes']
            and attempts<=600 and reserved<=2*GIB and db.execute(
            "SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0]==8,'C_NETWORK_COSTS_RETAINED')
    finally:db.close()
    return dict(status='C_F0_METADATA_CLOSEOUT_NOT_PAYLOAD_ACCEPTANCE',files=cp['files'],
        original_container_id=b2.CID,original_exit_code=1,original_failure_sha256=FAILURE,
        checkpoint_sha256=CHECKPOINT,capture_registration_sha256=b2.REG_SHA,
        capture_source_zip_sha256=b2.SOURCE_SHA,original_costs=failure,
        captured_files=248,http_attempts=attempts,response_charged_bytes=reserved,
        consumer_released=False,raw_deleted=0,prior_budgets_reset=False,payload_read_bytes=0)


def readiness(attestation,observed):
    require(attestation['status']=='C_F0_METADATA_CLOSEOUT_NOT_PAYLOAD_ACCEPTANCE'
        and attestation['original_exit_code']==1 and attestation['checkpoint_sha256']==CHECKPOINT
        and attestation['original_failure_sha256']==FAILURE and len(attestation['files'])==248
        and observed['actual_exit_code']==0 and observed['oom'] is False and observed['restarts']==0,
        'C_F0_ACTUAL_CLEAN_EXIT_AND_RETAINED_FAILURE')
    return dict(status='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE',capture_generation='n01-b2',files=248,
        rows=sum(v['rows'] for v in attestation['files']),parts=sum(v['parts'] for v in attestation['files']),
        observed=dict(observed,status='C_F0_CLEAN_CLOSEOUT_NOT_ORIGINAL_CAPTURE_EXIT0'),
        result_sha256=digest(attestation),checkpoint_sha256=CHECKPOINT,consumer_released=False)


def verify_capture(root,run,reg):
    attestation=bounded(Path(run)/'f0-result.json',reg['readiness']['result_sha256'])
    observed=bounded(Path(run)/'f0-observed.json')
    require(sha(Path(root)/'n01-b2-checkpoint.json')==CHECKPOINT
        and sha(Path(root)/'registration.json')==PINS['registration.json']
        and sha('/capture/n01-b2-failure.json')==FAILURE
        and sha('/capture/n01-b2-source.zip')==b2.SOURCE_SHA
        and sha('/s1/result.json')==PINS['s1/result.json'],'C_RETAINED_CAPTURE_PINS')
    return readiness(attestation,observed),attestation
