"""One metadata-only N2 activation; never starts tests, workers or a queue.

Run as Bobby from the scoped repository, after source tests and local commit.
The one-use receipt freezes the owner's exact reply, old receipts and budgets.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from tools.okx_overnight import night_n2 as n
from tools.okx_overnight import packet_c as c
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json, host_admission
from collectors.okx.core30 import monitor_health
from tools.run_okx_nonbook_t1_20261112 import IDENTITY, POLICY, IMAGE

R2 = n.RUNTIME/'state/okx_historical/phase_venue_compat/20261113-v02-v1/recovery-r2'
MANIFEST_PATH = n.RUNTIME/'storage/_primus_metadata/release_manifest.json'
SOURCES = ('tools/okx_overnight/night_n2.py',
           'tools/okx_overnight/night_n2_activate.py',
           'tests/test_okx_n2_authority.py')


def read(path, *, maximum=4*n.MIB):
    path = Path(path)
    n.require(path.resolve() == path and path.is_file() and not path.is_symlink(),
              'N2_PHYSICAL_REGULAR_METADATA')
    before = path.stat()
    n.require(0 < before.st_size <= maximum, 'N2_METADATA_SIZE')
    raw = path.read_bytes()
    after = path.stat()
    key = lambda st: (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
    n.require(key(before) == key(after) and len(raw) == before.st_size,
              'N2_METADATA_CHANGED_DURING_READ')
    return raw, dict(path=str(path), sha256=hashlib.sha256(raw).hexdigest(),
                     device=before.st_dev, inode=before.st_ino, bytes=before.st_size,
                     mtime_ns=before.st_mtime_ns, ctime_ns=before.st_ctime_ns)


def state(name):
    doc = json.loads(subprocess.check_output(
        ['sudo', '-n', 'docker', 'inspect', name], text=True, timeout=20))[0]
    n.require(doc['Image'] == IMAGE, 'N2_EXACT_EXISTING_HMD_IMAGE')
    return dict(container_id=doc['Id'], image=doc['Image'], state=doc['State'],
                restart_count=doc['RestartCount'])


def collect():
    n.require(os.getuid() == 1000 and Path.cwd().resolve() == n.REPO,
              'N2_BOBBY_EXACT_CHECKOUT')
    n.require(subprocess.check_output(['git', 'branch', '--show-current'], text=True).strip()
              == 'feat/option-ingestion', 'N2_BRANCH')
    proposal, proof = read(n.REPO/n.PROPOSAL)
    n.require(proof['sha256'] == n.PROPOSAL_SHA, 'N2_OWNER_APPROVED_PROPOSAL_BYTES')
    pins = {}
    for filename in SOURCES:
        raw, pin = read(n.REPO/filename)
        committed = subprocess.check_output(['git', 'show', 'HEAD:'+filename])
        n.require(raw == committed, 'N2_BOOTSTRAP_SOURCE_CLEAN_COMMITTED:'+filename)
        pins[filename] = pin['sha256']
    manifest_raw, manifest_pin = read(MANIFEST_PATH)
    n.require(manifest_pin['sha256'] == n.MANIFEST, 'N2_INITIAL_CANONICAL_MANIFEST_PIN')
    manifest = json.loads(manifest_raw)
    references = {d['dataset_id']: d for d in manifest['datasets']
                  if d['dataset_id'] in {'okx_core_history_v1', 'okx_rfq_public_executions_v1',
                                         'okx_nitro_market_history_v1'}}
    n.require(len(references) == 3, 'N2_EXISTING_L_QR_REFERENCES_REQUIRED')
    controls = json.loads(subprocess.check_output(
        ['sudo', '-n', '/usr/bin/python3', '-I', '-B',
         '/etc/primus-hmd-volume/guard.py', '--require-active'], text=True, timeout=20))
    n.require(controls['status'] == 'ACTIVE_BINDINGS_VERIFIED', 'N2_ACTIVE_GUARDED_VOLUME')
    policy_raw, policy = read('/etc/primus-hmd-volume/policy.json')
    identity_raw, identity = read(IDENTITY)
    n.require(policy['sha256'] == POLICY and identity['sha256'] == c.IDENTITY_SHA
              and Path('/proc/sys/kernel/random/boot_id').read_text().strip() == n.BOOT,
              'N2_POLICY_IDENTITY_CLOCK_DOMAIN')
    host = host_admission(bulk=n.RUNTIME/'state/okx_historical', local=n.RUNTIME/'logs')
    health = monitor_health(n.RUNTIME/'state/monitoring/discord_monitor.json', time.time())
    n.require(health['healthy'], 'N2_MONITOR_HEALTHY')
    paths = {'c_activation': c.RUN/'activation.json', 'c_source': c.RUN/'source.zip',
             'c_members': c.RUN/'source-members.json',
             'b2_failure': c.CAPTURE/'n01-b2-failure.json',
             'b2_checkpoint': n.RUNTIME/'state/okx_historical/phase_h06_nonbook/20261112-T1-v1/n01-b2-checkpoint.json',
             **{'v03_'+key.replace('.json', ''): c.VENUE/key for key in c.V_PINS},
             **{'r2_'+key.replace('.json', '').replace('.zip', ''): R2/key
                for key in ('registration.json', 'result.json', 'coverage.json', 'source.zip')}}
    inputs = {label: read(path)[1] for label, path in paths.items()}
    n.require(inputs['c_activation']['sha256'] == '254f40df0c57508e482f32a96ad9f71707a8a8be11c9e2385d4dc415561913c7'
              and inputs['c_source']['sha256'] == 'a936fe249c2e68f7ced176212a2baa4227f455c67d58f8843c73875b23f3a894'
              and inputs['b2_failure']['sha256'] == c.FAILURE
              and inputs['b2_checkpoint']['sha256'] == c.CHECKPOINT, 'N2_EXACT_RETAINED_C_B2')
    for name, pin in c.V_PINS.items():
        n.require(inputs['v03_'+name.replace('.json', '')]['sha256'] == pin,
                  'N2_V03R1_INPUT_PIN')
    reg = json.loads(read(R2/'registration.json')[0])
    result = json.loads(read(R2/'result.json')[0])
    coverage = json.loads(read(R2/'coverage.json')[0])
    n.require(reg['source_zip_sha256'] == inputs['r2_source']['sha256']
              and result['status'] == 'V02R2_PRIVATE_FINISHED_WITH_EXPLICIT_QUARANTINE'
              and result['failure'] is None and result['consumer_released'] is False
              and coverage['quarantined'] == result['quarantined'], 'N2_R2_SETTLED_RECEIPTS')
    quarantine = sorted((q['binding'], q['request']['instrument']['inst_id'])
                        for q in coverage['quarantined'])
    n.require(len(quarantine) == len(set(x[0] for x in quarantine)) == 70,
              'N2_MASK_FIXED_BEFORE_PAYLOAD_AUDIT')
    r2 = state('primus-hmd-okx-venue-v02r2-20261113-v1')
    n.require(not r2['state']['Running'] and r2['state']['Status'] == 'exited'
              and r2['state']['ExitCode'] == 0 and not r2['state']['OOMKilled']
              and r2['restart_count'] == 0, 'N2_R2_ACTUAL_CLEAN_TERMINAL')
    c_state = dict(line.split('=', 1) for line in subprocess.check_output(
        ['sudo', '-n', 'systemctl', 'show', 'primus-hmd-okx-c-20261113.service',
         '-p', 'ActiveState', '-p', 'SubState', '-p', 'Result', '-p', 'CPUUsageNSec',
         '-p', 'MemoryCurrent'], text=True, timeout=20).splitlines())
    inputs.update(manifest=manifest_pin, proposal=proof, policy=policy, identity=identity,
                  mask70=quarantine, mask70_sha256=n.digest(quarantine),
                  r2_actual=r2, c_observed=c_state,
                  c_dispatch=n.c_admission(c_state, {p.name for p in c.RUN.iterdir()}),
                  accepted_reference_entries=references,
                  host=host, monitor=health, mount=controls,
                  old_a1_minimum_debits=dict(cpu_seconds=430, read_bytes=1024*n.MIB+55106497,
                                            metadata_output_bytes=128*n.MIB),
                  prior_capture_costs_preserved=True)
    return inputs, pins, manifest_raw


def activate():
    n.require(os.environ.get(n.APPROVAL_ENV) == n.OWNER_REPLY, 'N2_EXACT_EXPLICIT_OWNER_APPROVAL')
    n.require(not n.RUN.exists(), 'N2_ACTIVATION_ONE_USE_NO_OVERWRITE')
    inputs, pins, manifest_raw = collect()
    document = n.activation(inputs, pins, registered_epoch=time.time())
    n.validate_activation(document, now=time.time())
    # All guards/pins/terminal checks precede the first runtime mutation.
    n.RUN.parent.mkdir(mode=0o750, exist_ok=True)
    n.RUN.mkdir(mode=0o750)
    exclusive_bytes(n.RUN/'manifest-before.json', manifest_raw)
    exclusive_json(n.RUN/'approval.json', dict(owner_reply=n.OWNER_REPLY,
                    proposal_sha256=n.PROPOSAL_SHA, proposal_commit=n.PROPOSAL_COMMIT,
                    goal_started_epoch=n.GOAL_STARTED, old_authorities_unchanged=True))
    exclusive_json(n.RUN/'source-members.json', pins)
    exclusive_json(n.RUN/'activation.json', document)
    exclusive_json(n.RUN/'progress.json', dict(status='N2_ACTIVE_OBSERVE_C_PREPARE_INDEPENDENT_BRANCHES',
                    at_epoch=time.time(), deadline_epoch=n.DEADLINE,
                    c_dispatch=inputs['c_dispatch'], network_requests=0, raw_deleted=0,
                    consumer_released=False, worker_started=False))
    print(json.dumps(dict(status='N2_OWNER_APPROVAL_AND_ACTIVATION_RECORDED',
          activation_sha256=n.digest(document), run=str(n.RUN), deadline_epoch=n.DEADLINE,
          c_dispatch=inputs['c_dispatch'], network_requests=0, worker_started=False)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--activate-approved', action='store_true')
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    n.require(args.activate_approved != args.check, 'N2_SELECT_ONE_MODE')
    if args.check:
        inputs, pins, _ = collect()
        print(json.dumps(dict(status='N2_METADATA_CHECK_ONLY', inputs=inputs,
                             source_sha256=pins, runtime_mutated=False)))
    else:
        activate()
