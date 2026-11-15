"""Explicit new zero-worker V06 audit generation; no old pin/cap/clock edits."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

from collectors.okx.nonbook_t1 import require
from storage_manifest import validate_accepted_release_manifest
from tools.okx_overnight import v06_audit_runtime as shared

MIB, CAPS = shared.MIB, shared.CAPS
PREP_STARTED, DEADLINE = shared.PREP_STARTED, shared.DEADLINE
INPUT_PINS = shared.INPUT_PINS
RUN = shared.RUN.with_name('20261115-source-r2')
NAME = 'primus-hmd-okx-v06-source-audit-20261115-r2'
UNIT = NAME+'.service'
PACKET = 'V06-SOURCE-AUDIT-R2-20261115'
ENTRY_MODULE = 'tools.okx_overnight.v06_audit_r2'
APPROVAL_ENV = 'PRIMUS_HMD_V06_AUDIT_R2_20261115_APPROVED'
SOURCE_PACKET = shared.REPO/'configs/okx_v06_source_audit_r2_20261115.json'
MANIFEST = '754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284'
OLD_MANIFEST = 'dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8'
OLD_RUN, OLD_NAME = shared.RUN, shared.NAME
OLD_REG_PIN = '97c7bb9b627be0ddd6242bc85237f1b0c4beeff66e235633e5cab9e8630db438'
OLD_ZIP_PIN = 'd9d92b79daa43e667e311e712855eb80ced52693c44ed3153c125cf3ba24a26a'
JOURNAL_PIN = 'b7b6930b2ebce3d6d8162e0d81b3d234bc2500eabf167f74d767b8b197fbb055'
PRIOR = dict(cpu_seconds=1080, read_bytes=1536*MIB, output_bytes=32*MIB, temp_bytes=0)
PREP_CPU, CONTROLLER_CPU = 360, 180
CPU_DEBIT = PRIOR['cpu_seconds']+PREP_CPU+CONTROLLER_CPU
READ_DEBIT, OUTPUT_RESERVE = PRIOR['read_bytes']+768*MIB, PRIOR['output_bytes']+16*MIB
CONTROLLER_READ = 512*MIB
TESTS = [*shared.TESTS, 'tests.test_okx_v06_audit_r2']
OKX_INDEX_PINS = {
    'okx_orderbook_v1': 'd2c8a324c697ea5747675194466f335f548059bf1b55734958e9864d70cb9f2f',
    'okx_eth_coin_derivatives_v1': '30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84',
    'okx_rfq_public_executions_v1': '5b0199f4d8cf4403ef24bdc96b0f62051946ec92d1d90c7a06a3f0b3646f1b9c',
    'okx_nitro_market_history_v1': '5b0199f4d8cf4403ef24bdc96b0f62051946ec92d1d90c7a06a3f0b3646f1b9c',
    'okx_core_history_v1': 'fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e',
    'okx_daily_universe_v1': 'cc16c93b2d1d736c111b1d287ae17c51d02ef49735f0d3de4714a431f056751e',
    'okx_futures_metrics_5m_v1': '40a6f2e57c3cea83a9b623f2e3df02bfe975f004e3fda734fa15ce4781b69375',
    'okx_ohlcv_1m_v1': '5f86ee842878bb8d2a13f0d8d8b4497466cd29db00986592a48b6c2c9c3320d0',
}


def validate_predecessor(registration, source_zip, unit, ids, started, sizes, journal):
    """A real failed pre-worker queue, never a retry of an audit/capture start."""
    require(hashlib.sha256(registration).hexdigest() == OLD_REG_PIN
        and hashlib.sha256(source_zip).hexdigest() == OLD_ZIP_PIN
        and hashlib.sha256(journal).hexdigest() == JOURNAL_PIN,
        'V06_R2_AUTHENTIC_PRIOR_FAILURE')
    old = shared.control_json(registration)
    charged = old['prior_queue']['charged_resources']
    require(old['caps'] == CAPS and old['input_pins'] == INPUT_PINS
        and old['manifest_sha256'] == OLD_MANIFEST and old['source_zip_sha256'] == OLD_ZIP_PIN
        and old['prep_started_epoch'] == PREP_STARTED and old['hard_deadline_epoch'] == DEADLINE
        and charged == shared.PRIOR
        and charged['cpu_seconds']+old['prep_cpu_debit']+old['controller_cpu_reserve'] == PRIOR['cpu_seconds']
        and old['read_debit'] == PRIOR['read_bytes'] and old['output_reserve'] == PRIOR['output_bytes']
        and old['max_starts'] == 1 and old['retries'] == 0,
        'V06_R2_ALL_PRIOR_RESERVES_CLOCK_RETAINED')
    require(unit == dict(Id=OLD_NAME+'.service', ActiveState='failed', MainPID='0',
            Result='exit-code', ExecMainStatus='1') and ids == [] and started is False
        and sizes['temp_bytes'] == 0 and sizes['output_bytes'] <= PRIOR['output_bytes']
        and b'V06_AUDIT_UNCHANGED_MANIFEST' in journal
        and b'line 235, in host_checks' in journal,
        'V06_R2_ACTUAL_FAILED_BEFORE_WORKER')
    return dict(registration_sha256=OLD_REG_PIN, source_zip_sha256=OLD_ZIP_PIN,
        journal_sha256=JOURNAL_PIN, unit=OLD_NAME+'.service', actual_unit=unit,
        allocated=sizes, worker_starts_consumed=0, charged_resources=PRIOR,
        old_manifest_sha256=OLD_MANIFEST, old_costs_reset=False)


def prior_queue():
    from tools.okx_overnight.a1_meter import allocation
    def read(name, cap):
        path = OLD_RUN/name
        require(not path.is_symlink() and 0 < path.stat().st_size <= cap,
            'V06_R2_BOUNDED_PRIOR_METADATA')
        raw = path.read_bytes()
        require(len(raw) <= cap, 'V06_R2_PRIOR_READ_BOUND')
        return raw
    raw = subprocess.check_output(['sudo','-n','systemctl','show',OLD_NAME+'.service',
        '--property=Id,ActiveState,MainPID,Result,ExecMainStatus'], timeout=20)
    names = subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=^/'+OLD_NAME+'$','--format','{{.ID}}'], timeout=20)
    journal = subprocess.check_output(['sudo','-n','journalctl','-b','_PID=3886077',
        '--no-pager','-o','cat'], timeout=20)
    require(len(raw) <= 4096 and len(names) <= 130 and 0 < len(journal) <= 8192,
        'V06_R2_PRIOR_OBSERVATION_BOUND')
    unit = dict(line.split('=',1) for line in raw.decode().splitlines())
    started = any((OLD_RUN/name).exists() or (OLD_RUN/name).is_symlink()
        for name in ('launch.json','command.json','control/worker-registration.json'))
    return validate_predecessor(read('control/registration.json',128*1024),
        read('source.zip',MIB),unit,names.decode().splitlines(),started,allocation(OLD_RUN),journal)


def baseline_document(raw):
    """Accept one explicitly pinned new baseline, not a guessed old/new diff."""
    require(0 < len(raw) <= 64*1024 and hashlib.sha256(raw).hexdigest() == MANIFEST,
        'V06_R2_EXPLICIT_NEW_BASELINE_PIN')
    doc = validate_accepted_release_manifest(shared.control_json(raw))
    refs = {item['dataset_id']: item['release_index_reference']['sha256']
        for item in doc['datasets'] if item['dataset_id'].startswith('okx')}
    require(len(doc['datasets']) == 19 and refs == OKX_INDEX_PINS,
        'V06_R2_EXISTING_EIGHT_OKX_RELEASES')
    return dict(manifest_sha256=MANIFEST, status=doc['status'], okx_release_index_sha256=refs,
        old_manifest_sha256=OLD_MANIFEST, exact_old_new_diff='UNKNOWN_OLD_PREIMAGE_UNAVAILABLE',
        old_registration_modified=False, canonical_manifest_modified=False)


def validate_baseline():
    path = shared.RUNTIME/'storage/_primus_metadata/release_manifest.json'
    require(not path.is_symlink() and 0 < path.stat().st_size <= 64*1024,
        'V06_R2_BASELINE_FILE_BOUND')
    return baseline_document(path.read_bytes())


def validate_source_packet(value):
    require(value['packet'] == PACKET and value['provider_gets'] == 0
        and value['publication'] is False and value['old_costs_reset'] is False
        and value['prior_queue_source_zip_sha256'] == OLD_ZIP_PIN
        and value['prior_failure_journal_sha256'] == JOURNAL_PIN
        and value['cpu_debit'] == CPU_DEBIT and value['read_debit'] == READ_DEBIT
        and value['output_reserve'] == OUTPUT_RESERVE
        and value['okx_release_index_sha256'] == OKX_INDEX_PINS,
        'V06_R2_EXPLICIT_POLICY_AND_COMPLETE_DEBITS')


def validate_registration(reg):
    require(reg['packet'] == PACKET and reg['manifest_sha256'] == MANIFEST
        and reg['caps'] == CAPS and reg['input_pins'] == INPUT_PINS
        and reg['prep_started_epoch'] == PREP_STARTED and reg['hard_deadline_epoch'] == DEADLINE
        and reg['prep_cpu_debit'] == PREP_CPU and reg['controller_cpu_reserve'] == CONTROLLER_CPU
        and reg['read_debit'] == READ_DEBIT and reg['output_reserve'] == OUTPUT_RESERVE
        and reg['prior_queue']['registration_sha256'] == OLD_REG_PIN
        and reg['prior_queue']['charged_resources'] == PRIOR
        and reg['prior_queue']['worker_starts_consumed'] == 0
        and reg['max_starts'] == 1 and reg['retries'] == 0
        and reg['old_costs_reset'] is False and reg['consumer_released'] is False
        and reg['provider_gets'] == 0 and reg['tests'] == TESTS,
        'V06_R2_REGISTERED_POLICY_UNCHANGED')


def register():
    return shared.register(context=sys.modules[__name__])


def run(pin):
    return shared.run(pin, context=sys.modules[__name__])


def inside(pin):
    return shared.inside(pin, context=sys.modules[__name__])


if __name__ == '__main__':
    print(json.dumps(dict(status='SOURCE_ONLY_NOT_ACTIVATED', packet=PACKET,
        caps=CAPS, deadline_epoch=DEADLINE, cpu_debit=CPU_DEBIT, read_debit=READ_DEBIT)))
