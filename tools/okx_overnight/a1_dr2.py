"""Explicit finite DR2 successor; old consumed starts/ledgers stay unchanged."""
import json
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import a1_dr1 as old, a1_calibration as cal

MIB, GIB = 1024**2, 1024**3
PACKET = 'A1-DR2-20261114'
STARTED, DEADLINE = 1794665497, 1794708697  #14:11:37UTC14Nov--02:11:37UTC15Nov
RUN = old.RUN.parent/'20261114-A1-DR2-v1'
SOURCE_ROOT = 'tools/okx_overnight/a1_dr2_control.py'
APPROVAL_ENV = 'PRIMUS_HMD_OKX_A1_DR2_20261114_APPROVED'
SOURCE_PACKET = old.old.n.REPO/'configs/okx_a1_dr2_source_20261114.json'
CAPS = dict(old.CAPS, wall_seconds=12*3600)
PIPELINE_TEMP_CAP = 104*GIB
PREP_CPU, PREP_READ, PREP_OUTPUT = 300, 128*MIB, 16*MIB
CONTROL_CPU, CONTROL_READ = 1200, 8*GIB
TESTS = cal.TESTS+['tests.test_okx_a1_proof_reuse','tests.test_okx_a1_resume_fit','tests.test_okx_a1_dr2']
CAL_RECEIPTS = {
    'out/measurements.json': 'd9da819838edf03730f3b476da14be9a731f07d4d1db744324d4af9ccfcccc2d',
    'out/terminal.json': '369ac3ec8717d5ed020ccc92c14f408035cfb9d60241c3ef2a6acad595b12bd5',
    'completion.json': '1ae02ef057facbccdd31b028a6e6bffb35d0965b38ed896cdb543c7709b93560',
}
SEMANTICS = (*old.old.SEMANTIC_FILES, 'tools/okx_overnight/a1_db_prefix.py')


def retained(cal_root, dr1_root):
    """Bounded metadata/stat only. No payload hash/DB open/mutable journal."""
    cal_root, dr1_root = Path(cal_root), Path(dr1_root)
    require(all(sha(cal_root/name) == pin for name, pin in CAL_RECEIPTS.items())
        and all(sha(dr1_root/name) == pin for name, pin in cal.RECEIPTS.items()),
        'DR2_AUTHENTIC_CAL_DR1_RECEIPTS')
    completion = json.loads((cal_root/'completion.json').read_bytes())
    require(completion['status'] == 'CAL1_MEASUREMENT_COMPLETE_NOT_ACCEPTANCE'
        and completion['failure'] is None and completion['worker']['groups'] == 8,
        'DR2_REAL_WHOLE_PART_MEASUREMENTS')
    samples = json.loads((cal_root/'out/measurements.json').read_bytes())
    dbs = {}
    for i, key in enumerate(sorted(samples)):
        path = cal_root/f'out/pilot/group-{i}/_scratch/reconciliation.duckdb'
        require(path.resolve() == path and path.is_file() and not path.is_symlink(),
            'DR2_PHYSICAL_MEASURED_DB_STAT')
        st = path.stat(); dbs[key] = dict(bytes=st.st_size,
            signature=[st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns])
    dr1 = json.loads((dr1_root/'completion.json').read_bytes())
    reg = json.loads((dr1_root/'registration.json').read_bytes())
    original_cpu = dr1['worker_terminal']['cpu_seconds_charged']+dr1['controller']['process_tree_cpu_seconds']
    # Retain conservative old allocations even where historical counters already
    # include another generation. No old failed output is erased/refunded.
    return dict(samples=samples, database_stats=dbs,
        cpu_seconds_debit=original_cpu+completion['final_cpu_seconds'],
        older_read_tail='UNKNOWN_NOT_REFUNDED',
        spent_read_lower_bound=dr1['old_read_known_lower_bound']
            +dr1['worker_terminal']['read_bytes_charged']+dr1['controller']['process_io']['rchar']
            +completion['final_read_bytes'],
        allocations=dict(temp_bytes=reg['retained_temp_bytes_debit']
                +dr1['worker_terminal']['observed_resources']['temp_bytes']
                +completion['all_resources']['temp_bytes'],
            output_bytes=reg['metadata_output_bytes_debit']
                +dr1['worker_terminal']['observed_resources']['output_bytes']
                +completion['all_resources']['output_bytes']))


def registered(packet, pin, members):
    require(packet['packet'] == PACKET and packet['started_epoch'] == STARTED
        and packet['deadline_epoch'] == DEADLINE and DEADLINE <= old.DEADLINE
        and packet['source_zip_sha256'] == pin and packet['members'] == members
        and packet['caps'] == CAPS and packet['manifest_sha256'] == old.old.MANIFEST
        and packet['pipeline_temp_cap'] == PIPELINE_TEMP_CAP and packet['max_starts'] == 1
        and packet['retries'] == 0 and packet['prior_budgets_reset'] is False
        and packet['cal_receipts'] == CAL_RECEIPTS and packet['dr1_receipts'] == cal.RECEIPTS,
        'DR2_REGISTERED_EXACT_FINITE_PACKET')


def completed(actual, terminal):
    state = actual['State']
    require(state['Status'] == 'exited' and state['ExitCode'] == 0 and not state.get('Error')
        and all(state.get(k) is False for k in ('Running','OOMKilled','Dead','Restarting','Paused'))
        and actual['RestartCount'] == 0, 'DR2_ACTUAL_CLEAN_EXIT')
    result = terminal['result']
    require(terminal['status'] == 'DR2_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'
        and terminal['failure'] is None and terminal['consumer_released'] is False
        and result['acceptance']['source_rows'] == 145113167
        and result['acceptance']['gap_buckets'] == 0
        and result['acceptance']['expected_intervals_complete'] is True
        and result['source_proof_verified'] is True
        and result['all248_raw_ledger_part_hashes_verified'] is True
        and result['network_requests'] == result['raw_deleted'] == 0,
        'DR2_FULL_ACTUAL_RESULT')
    require(terminal['cpu_seconds_charged'] <= CAPS['cpu_seconds']
        and terminal['read_bytes_charged'] <= CAPS['read_bytes']
        and terminal['observed_resources']['temp_bytes'] <= CAPS['temp_bytes']
        and terminal['observed_resources']['output_bytes'] <= CAPS['output_bytes']
        and terminal['finished_epoch'] <= DEADLINE, 'DR2_FINAL_CAPS')
