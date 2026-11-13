"""Exact owner-approved B1 only; never renew N02--N05 or a consumed attempt."""
import json
import math
from pathlib import Path
import sqlite3

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import INVENTORY, require
from collectors.okx.nonbook_transport import CEILINGS
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.n01_batch import CHECKPOINT, CHECKPOINT_SHA

GIB = 1024**3
APPROVAL = 'PRIMUS_HMD_N01_B1_20261113_APPROVED'
PROPOSAL = '7c4b628c295c9d46a66728c4141078d6c37f120bd5c3d8389d3004b2e49e3963'
LATEST = 1794618000  # 08:00 Asia/Saigon14Nov2026, NOT N's global deadline.
CPU_DEBIT = 31511  # 30511 settled +1000 conservative ALL preparation.
READ_DEBIT = 14117779517
OUTPUT_DEBIT = 18552786944
ORIGINAL = '763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf'
OLD_CID = '2fe2f35b5472f5e4332e13afd5f3230c54b5b1a2419dbc9c67d25d3c961d199e'
BOOT = '256e89c6-ea8a-4619-bcf8-52181dd05cd5'
MANIFEST = '4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8'
IDENTITY_SHA = '66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc'
T1_PINS = {CHECKPOINT: CHECKPOINT_SHA, 'registration.json': ORIGINAL,
    'download/downloads.sqlite': '9d648aeb2de16a5908fd0bcc14ea8773f19bc7f84e3666a20be0f9bd9b82cfe8',
    'recovery-r2-qualification.json': 'e53e5e0533c3f4162ffd39e4ef01db0a4245521a1dda6f2b6091be4addef53d6'}
N_PINS = {
    'activation.json': '56bb9310943d89f89a68a7eaeed1b5067a89a21ca82334ed1a93eee729a1a195',
    'n01-a1-source.zip': 'd53aecc0c61faf02d7e22ede803683a653a0e8f4dea1f6521d5770667ae700f8',
    'n01-a1-registration.json': 'd7c21ed33f45a71c6ee560b9890ccd8065813ea9e6a2ece2d19a444748ce91b0',
    'n01-a1-launch.json': 'b95b051ec5e039d7449ab7d6881fe721976a104f75036338691143febcb22dd9',
    'n01-a1-failure.json': 'dc928244bd455cc5becb102eea73bc2c36fab469adfa6927df4cc2769d439ae5',
    'n01-a1-progress.json': 'a0bf0730b8497263b99d791eef4611693eff30735c0e1af25f6d35fe463d2fb3'}


def amendment(activation, *, cpu_debit=CPU_DEBIT, read_debit=READ_DEBIT):
    require(type(activation) in (int, float) and math.isfinite(activation)
        and 1794568817 <= activation <= LATEST-900, 'B1_ADMISSION_WINDOW')
    require(type(cpu_debit) is int and CPU_DEBIT <= cpu_debit < 59940
        and type(read_debit) is int and READ_DEBIT <= read_debit < 64*GIB,
        'B1_NO_PREPARATION_DEBIT_RESET')
    return dict(schema='t1-n01-b1-batch-amendment-v1', status='OWNER_APPROVED_ONE_B1',
        proposal_sha256=PROPOSAL, activation_epoch=activation,
        deadline_epoch=min(activation+14400, LATEST), latest_epoch=LATEST,
        original_deadline_epoch=1794468479.2531164, original_registration_sha256=ORIGINAL,
        inventory_sha256=INVENTORY, terminal_pins=N_PINS, input_pins=T1_PINS,
        prior_cpu_seconds_charged=cpu_debit, prior_read_bytes_charged=read_debit,
        prior_output_bytes_charged=OUTPUT_DEBIT, total_cpu_seconds=60000,
        total_read_bytes=64*GIB, total_output_bytes=48*GIB,
        total_get=600, total_response_bytes=2*GIB, total_rest_crosschecks=24,
        cpu_count=2, memory_bytes=2*GIB, swap_bytes=0, max_starts=1,
        per_file_ledger_bytes=GIB, per_file_output_bytes=4*GIB,
        old_budgets_reset=False, publication_allowed=False, raw_deleted=0,
        extends_other_n_phases=False)


def validate_amendment(original_deadline, document, *, packet_sha256, inventory_sha256, now):
    expected = amendment(document['activation_epoch'],
        cpu_debit=document['prior_cpu_seconds_charged'], read_debit=document['prior_read_bytes_charged'])
    require(document == expected and original_deadline == expected['original_deadline_epoch']
        and packet_sha256 == ORIGINAL and inventory_sha256 == INVENTORY
        and type(now) in (int, float) and math.isfinite(now)
        and expected['activation_epoch'] <= now < expected['deadline_epoch']-60,
        'B1_AMENDMENT_AUTHORITY')
    return expected['deadline_epoch']


def review_terminal(root, run, docker, *, image):
    """Bounded metadata only; all183 payload hashes remain a worker task."""
    root, run = Path(root), Path(run)
    for base, pins in ((root, T1_PINS), (run, N_PINS)):
        for name, pin in pins.items():
            path = base/name
            require(path.resolve() == path and path.is_file() and path.stat().st_size <= 4*1024**2
                and sha(path) == pin, 'B1_SETTLED_PIN:'+name)
    state, host = docker['State'], docker['HostConfig']
    require(docker['Id'] == OLD_CID and docker['Image'] == image and docker['RestartCount'] == 0
        and state['Status'] == 'exited' and state['ExitCode'] == 1
        and not any(state[k] for k in ('Running', 'OOMKilled', 'Dead', 'Paused', 'Restarting', 'Error'))
        and host['NanoCpus'] == 2*10**9 and host['Memory'] == host['MemorySwap'] == 2*GIB
        and host['PidsLimit'] == 128 and host['ReadonlyRootfs']
        and host['RestartPolicy']['Name'] == 'no' and docker['Config']['User'] == '1000:1000',
        'B1_EXACT_OLD_TERMINAL')
    failure = json.loads((run/'n01-a1-failure.json').read_bytes())
    require(failure['reason'] == 'NONBOOK_PART_CAP' and failure['completed_files'] == 183
        and failure['raw_deleted'] == 0 and failure['consumer_released'] is False
        and failure['total_cpu_seconds_charged'] == 29234.940043000002, 'B1_PART_CAP_ONLY')
    old = json.loads((root/'registration.json').read_bytes())
    tasks = {t['logical_file_key']: t for t in old['tasks']}
    import hashlib
    binding = hashlib.sha256(encoded(dict(schema='t1-download-journal-v1', packet=ORIGINAL,
        inventory=INVENTORY, tasks=tasks, limits=dict(CEILINGS, interval_seconds=1.01),
        deadline=old['deadline_epoch'], clock_domain=old['clock_domain']))).hexdigest()
    path = root/'download/downloads.sqlite'
    require(not any(Path(str(path)+s).exists() for s in ('-wal', '-journal')), 'B1_SETTLED_JOURNAL')
    db = sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)
    try:
        require(db.execute('SELECT binding FROM meta').fetchall() == [(binding,)], 'B1_OLD_BINDING')
        rows = db.execute('SELECT k,spec,state FROM tasks').fetchall()
        require(len(rows) == 248 and {k: s for k,s,_ in rows} == {k: encoded(t).decode() for k,t in tasks.items()}
            and sum(s == 'CAPTURED' for _,_,s in rows) == 184
            and sum(s == 'PENDING' for _,_,s in rows) == 64, 'B1_ORIGINAL_TASK_STATES')
        network = db.execute('SELECT count(*),sum(reserved) FROM attempts').fetchone()
        require(network == (192, 687610927) and db.execute(
            "SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0] == 8,
            'B1_NETWORK_DEBITS')
    finally:
        db.close()
    return dict(status='EXACT183_TERMINAL_METADATA_NOT_PAYLOAD_ACCEPTANCE', old_container_id=OLD_CID,
        terminal_pins=N_PINS, input_pins=T1_PINS, completed_files=183,
        http_attempts_charged=192, response_bytes_charged=687610927, rest_crosschecks_charged=8)


def fence(*, now, amended, cpu, reads, output):
    require(all(type(v) in (int, float) and math.isfinite(v) and v >= 0
        for v in (now, cpu, reads, output)), 'B1_FINITE_ACCOUNTING_REQUIRED')
    require(now < amended['deadline_epoch']-60, 'B1_WALL_FINALIZATION_RESERVE')
    require(cpu < 60000-60, 'B1_CPU_FINALIZATION_RESERVE')
    require(reads < 64*GIB-128*1024**2, 'B1_ALL_READ_RESERVE')
    require(output < 48*GIB-64*1024**2, 'B1_ALL_OUTPUT_RESERVE')
