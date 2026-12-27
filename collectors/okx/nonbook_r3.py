"""Owner-approved ONE precision recovery: immutable evidence, no launcher/IO grant."""
from contextlib import closing
import hashlib
import math
from pathlib import Path
import sqlite3

from .history_ingest import encoded
from .nonbook_recovery import PINS, decode_receipt
from .nonbook_t1 import INVENTORY, require
from .numeric_archive import sha

R2_PINS = {
 'recovery-r2-registration.json': '35aa32b08887570b95de57a0598f8956681152437e3584f335d24489a98578f0',
 'recovery-r2-checkpoint.json': '52c0d1b0511bf0ac93ca2c75ac72ea1fb2da4de537a20cb4ec7118ac94331b3e',
 'recovery-r2-failure.json': '6a0d0b48747580c484bcc8f6eb18d709624425027aaad3027f5133f6d3d85cbd',
 'recovery-r2-qualification.json': 'e53e5e0533c3f4162ffd39e4ef01db0a4245521a1dda6f2b6091be4addef53d6',
 'recovery-r2-source.zip': '841e740268b14148d565e87694a55ddd322727c6f1b33c27bc143d56bf7e99d0',
 'recovery-r2-deadline-amendment.json': '3da93e712a4595c474ed24eb9a1dd06cb01f99684fc70fd902a443833ef2736c',
}
R2_CID = 'd7f3903c93f8d9a4e1230e67e0103b97425e9014ad9fa412326c50b7b811e5e6'
FAILED_KEY = 'e0994ae442833c0906db02f0ee180c258a8000a9f171b46516242a80a472b490'
FAILED_RAW = '9f88d61d046f0a4a6de575d2d1d5388ee4e09c307eb9fd4390674e106091c92a'
PRIOR_CPU = 1021
NETWORK = dict(attempts=96, charged_bytes=34090219, crosscheck_attempts=8, captured_files=88)
MIB = 1024**2


def amendment(activation_epoch):
    """Exact owner-approved 90 minutes, never refreshed after registration."""
    require(type(activation_epoch) in (int, float) and math.isfinite(activation_epoch)
        and activation_epoch >= 1794481200, 'T1_R3_ACTIVATION_TIME')
    return dict(schema='t1-r3-precision-amendment-v1', status='OWNER_APPROVED_ONE_T1_R3_90MIN_20261112',
        original_registration_sha256=PINS['registration.json'], inventory_sha256=INVENTORY,
        original_deadline_epoch=1794468479.2531164, previous_deadline_epoch=1794481200,
        previous_deadline_amendment_sha256=R2_PINS['recovery-r2-deadline-amendment.json'],
        r2_receipt_pins=R2_PINS.copy(), activation_epoch=activation_epoch, deadline_epoch=activation_epoch+5400,
        prior_cpu_seconds_charged=PRIOR_CPU, http_attempts_charged=96,
        response_bytes_charged=34090219, rest_crosschecks_charged=8,
        old_budgets_reset=False, raw_deleted=0, extra_retries=0,
        cpu_count=2, memory_bytes=2*1024**3, swap_bytes=0,
        total_cpu_seconds=5000, total_get=600, total_rest_crosschecks=24,
        total_response_bytes=2*1024**3, total_output_bytes=12*1024**3,
        complete_prefix_read_cap_bytes=512*MIB, scope_unchanged=True, publication_allowed=False)


def validate_amendment(original_deadline, document, *, packet_sha256, inventory_sha256, now):
    require(isinstance(document, dict) and 'activation_epoch' in document, 'T1_R3_AMENDMENT_SHAPE')
    expected = amendment(document['activation_epoch'])
    require(encoded(document) == encoded(expected) and original_deadline == expected['original_deadline_epoch']
        and packet_sha256 == expected['original_registration_sha256']
        and inventory_sha256 == expected['inventory_sha256']
        and type(now) in (int, float) and math.isfinite(now)
        and expected['activation_epoch'] <= now < expected['deadline_epoch']-10,
        'T1_R3_AMENDMENT_AUTHORITY')
    return expected['deadline_epoch']


def r3_cmd(zip_sha):
    bootstrap = ("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        "p=Path('/output/recovery-r3-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={zip_sha!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/nonbook_t1_r3_worker.py',run_name='__main__')")
    return ['-I','-B','-c',bootstrap]


def observe_terminal(document):
    """Only sanitized immutable container facts, never its environment."""
    from .nonbook_r2 import recovery_cmd
    state, config, host = document['State'], document['Config'], document['HostConfig']
    actual = dict(container_id=document['Id'], running=state['Running'], exit_code=state['ExitCode'],
        oom_killed=state['OOMKilled'], restart_count=document['RestartCount'],
        restart=host['RestartPolicy']['Name'], image=document['Image'], cpu_nanos=host['NanoCpus'],
        memory=host['Memory'], memory_swap=host['MemorySwap'], pids=host['PidsLimit'],
        user=config['User'], readonly_rootfs=host['ReadonlyRootfs'], cap_drop=host['CapDrop'],
        security_opt=host['SecurityOpt'], entrypoint=config['Entrypoint'],
        cmd_sha256=hashlib.sha256(encoded(config['Cmd'])).hexdigest())
    expected = dict(container_id=R2_CID, running=False, exit_code=1, oom_killed=False, restart_count=0,
        restart='no', image='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45',
        cpu_nanos=2000000000, memory=2147483648, memory_swap=2147483648, pids=128, user='1000:1000',
        readonly_rootfs=True, cap_drop=['ALL'], security_opt=['no-new-privileges'], entrypoint=['python'],
        cmd_sha256=hashlib.sha256(encoded(recovery_cmd('r2',R2_PINS['recovery-r2-source.zip']))).hexdigest())
    require(all(type(actual[k]) is type(v) and actual[k] == v for k,v in expected.items()),
            'T1_R3_EXACT_STOPPED_R2_REQUIRED')
    return actual


def review_terminal(root, original, *, guard, read_cap=16*MIB):
    """Read bounded evidence/journal only; full87 payload hash happens ONCE in worker."""
    root = Path(root).absolute();used=0;docs={}
    require(root.resolve() == root, 'T1_R3_PHYSICAL_ROOT')
    for name,pin in {**R2_PINS,'registration.json':PINS['registration.json']}.items():
        path=root/name
        require(path.resolve()==path and path.is_file() and path.stat().st_size<=4*MIB,
                'T1_R3_EVIDENCE_PATH_CAP')
        raw=path.read_bytes();used+=len(raw);guard()
        require(used<=read_cap and hashlib.sha256(raw).hexdigest()==pin, 'T1_R3_PRIOR_EVIDENCE_PIN')
        if name.endswith('.json'):docs[name]=decode_receipt(raw)
    require(encoded(original)==encoded(docs['registration.json']), 'T1_R3_ORIGINAL_PACKET')
    failed=docs['recovery-r2-failure.json'];checkpoint=docs['recovery-r2-checkpoint.json']
    require(failed['status']=='STOPPED_RETAINED_NO_AUTOMATIC_RETRY'
        and failed['reason']=='numeric value needs a new exact precision profile'
        and failed['completed_files']==87 and math.ceil(failed['total_cpu_seconds_charged'])==PRIOR_CPU
        and failed['raw_deleted']==0 and failed['consumer_released'] is False
        and checkpoint['status']=='PRIVATE_FILES_COMMITTED' and len(checkpoint['files'])==87,
        'T1_R3_TERMINAL_COST_OR_PREFIX')
    path=root/'download/downloads.sqlite'
    require(path.resolve()==path and path.stat().st_size<=8*MIB and not any(
        Path(str(path)+suffix).exists() for suffix in ('-wal','-journal')), 'T1_R3_QUIESCENT_LEDGER')
    # Two hashes plus a conservative complete SQLite read for the queries.
    ledger_sha=sha(path);used+=3*path.stat().st_size
    require(used<=read_cap, 'T1_R3_METADATA_READ_CAP')
    from .nonbook_transport import CEILINGS
    tasks={t['logical_file_key']:t for t in original['tasks']}
    require(len(tasks)==248 and len(original['pilot_file_keys'])==8, 'T1_R3_EXACT_TASK_COUNT')
    binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=PINS['registration.json'],
        inventory=INVENTORY,tasks=tasks,limits=dict(CEILINGS,interval_seconds=1.01),
        deadline=original['deadline_epoch'],clock_domain=original['clock_domain']))).hexdigest()
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1',uri=True,timeout=0)) as db:
        db.execute('PRAGMA query_only=ON')
        require(db.execute('SELECT binding FROM meta').fetchall()==[(binding,)], 'T1_R3_OLD_LEDGER_BINDING')
        saved={k:(spec,state,raw_sha) for k,spec,state,raw_sha in db.execute('SELECT k,spec,state,raw_sha FROM tasks')}
        require(set(saved)==set(tasks) and all(saved[k][0]==encoded(t).decode() and
            saved[k][1] in {'CAPTURED','PENDING'} for k,t in tasks.items()), 'T1_R3_LEDGER_TASK_STATE')
        network=dict(attempts=db.execute('SELECT count(*) FROM attempts').fetchone()[0],
            charged_bytes=db.execute('SELECT coalesce(sum(reserved),0) FROM attempts').fetchone()[0],
            crosscheck_attempts=db.execute("SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0],
            captured_files=sum(v[1]=='CAPTURED' for v in saved.values()))
    require(network==NETWORK and saved[FAILED_KEY][1:]==('CAPTURED',FAILED_RAW)
        and all(saved[r['logical_file_key']][1]=='CAPTURED' for r in checkpoint['files']),
        'T1_R3_NETWORK_COST_OR_CAPTURE_DRIFT')
    guard();require(sha(path)==ledger_sha, 'T1_R3_LEDGER_CHANGED')
    return dict(status='R3_TERMINAL_METADATA_VERIFIED_NOT_PAYLOAD_ACCEPTANCE', r2_receipt_pins=R2_PINS.copy(),
        ledger_sha256=ledger_sha, network=network, prior_cpu_seconds_charged=PRIOR_CPU,
        original_deadline_epoch=original['deadline_epoch'], read_charged_bytes=used)


def require_authority(registration, original, *, now):
    from .nonbook_deadline import amendment_sha
    document=registration['deadline_amendment']
    deadline=validate_amendment(original['deadline_epoch'],document,
        packet_sha256=PINS['registration.json'],inventory_sha256=INVENTORY,now=now)
    require(registration['status']=='OWNER_APPROVED_ONE_RETRY_T1_R3'
        and registration['deadline_epoch']==deadline
        and registration['original_deadline_epoch']==original['deadline_epoch']
        and registration['deadline_amendment_sha256']==amendment_sha(document)
        and registration['prior_cpu_seconds_charged']==PRIOR_CPU
        and registration['review']['r2_receipt_pins']==R2_PINS
        and registration['review']['network']==NETWORK
        and registration['old_budgets_reset'] is False and registration['raw_deleted']==0,
        'T1_R3_REGISTRATION_AUTHORITY')


def unused(root):
    """Any partial registration consumes this generation; never overwrite it."""
    root=Path(root)
    names=['numeric-recovery-v3',*[f'recovery-r3-{n}' for n in
        ('deadline-amendment.json','source.zip','registration.json','argv.json','launch.json',
         'checkpoint.json','result.json','failure.json','review.json','progress.json','monitor.json')]]
    require(not any((root/n).exists() or (root/n).is_symlink() for n in names),'T1_R3_ALREADY_USED')
