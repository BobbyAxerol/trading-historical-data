"""Bounded owner-approved F4-R proof and exact two-ledger closeout.

No provider IO, container create, manifest write or previous evidence rewrite.
Any partial cross-DB closeout leaves a durable intent and refuses admission.
"""
import ast
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time
import zipfile

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight import f_finish_budget as finite, n04_budget as daily
from tools.okx_overnight import f4r_authority as r, f4r_stop as stop
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

ROOT = activation.RUN/'f4r-20261119-v1'
OLD_ROOT = activation.RUN/'f4-production-completion-20261118-v1'
STAGE = activation.RUN/'f4-stage-1'
SHARED = activation.RUN/'f4-shared'
MIB = 1024**2
DE00 = 'de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86'
BRIDGE = '3e546723bfd8b5c7dc39b2dce233159ef40ec22153ebfc76b6d01fc4605d59e0'


def read(path, cap=4*MIB):return activation.read(Path(path), cap)
def sha(raw):return hashlib.sha256(raw).hexdigest()
def now_ms():return int(time.time()*1000)


def manifest_bridge(current, predecessor, reconciliation):
    """Exact retained bytes, not a claimed recovery of missing old1e1 bytes."""
    finite.require(sha(current) == r.MANIFEST and sha(predecessor) == DE00
        and sha(reconciliation) == BRIDGE, 'F4R_EXACT_MANIFEST_BRIDGE_INPUTS')
    old, new = json.loads(predecessor), json.loads(current)
    changes = []
    def walk(a, b, path=()):
        if type(a) is dict and type(b) is dict:
            finite.require(set(a) == set(b), 'F4R_NO_MANIFEST_STRUCTURE_DRIFT')
            for key in a:walk(a[key], b[key], path+(key,))
        elif type(a) is list and type(b) is list:
            finite.require(len(a) == len(b), 'F4R_NO_MANIFEST_DATASET_EXPANSION')
            for index, (x, y) in enumerate(zip(a, b)):walk(x, y, path+(index,))
        elif a != b:changes.append(path)
    walk(old, new)
    ids = [v['dataset_id'] for v in old['datasets']]
    index = ids.index('crypto_daily_matrix') if 'crypto_daily_matrix' in ids else None
    candidates = [i for i, value in enumerate(ids) if 'binance' in value and 'daily' in value]
    if index is not None:candidates.append(index)
    finite.require(len(candidates) == 1 and set(changes) == {
        ('updated_at',), ('datasets', candidates[0], 'audit_sha256')},
        'F4R_ONLY_BINANCE_DAILY_AUDIT_AND_TOP_UPDATED_AT')
    from tools.okx_overnight.f_finish_f4_ongoing import ELIGIBLE
    old_okx = {v['dataset_id']:v for v in old['datasets'] if v['dataset_id'] in ELIGIBLE}
    new_okx = {v['dataset_id']:v for v in new['datasets'] if v['dataset_id'] in ELIGIBLE}
    finite.require(len(old_okx) == 6 and old_okx == new_okx, 'F4R_SIX_FULL_DATASET_ENTRIES_IDENTICAL')
    return dict(schema='HMD_F4R_TRANSITIVE_MANIFEST_BRIDGE_V1', predecessor_sha256=DE00,
        retained_de00_to_1e1_reconciliation_sha256=BRIDGE, approved_old_pin=r.OLD_MANIFEST,
        approved_read_pin=r.MANIFEST, changed_paths=[list(v) for v in changes],
        six_entries_sha256=sha(finite.encoded(new_okx)), old_1e1_bytes_recovered=False,
        limitation='TRANSITIVE_RETAINED_PROOF_NOT_INVENTED_EXACT_1E1_BYTE_DIFF')


def precreate_proof():
    raw = read(STAGE/'canary/registration.json');failure = read(STAGE/'canary/production-failure.json')
    finite.require(sha(raw) == r.OLD_REGISTRATION and sha(failure) == r.OLD_FAILURE,
                   'F4R_EXACT_RETAINED_PRECREATE_FAILURE_BYTES')
    reg, fault = json.loads(raw), json.loads(failure)
    finite.require(reg['finite_token'] == r.OLD_FINITE and reg['daily_work_token'] == r.OLD_SHARED
        and reg['source_zip_sha256'] == r.OLD_SOURCE and type(reg['deadline_epoch']) is float
        and fault == dict(error_type='QualificationError', original_holds_retained=True,
            reason='F4_WORKER_ORIGINAL_FINITE_CLOCK', status='STOP_RETAINED_NO_RETRY'),
        'F4R_IDENTIFIED_REGISTRATION_CLOCK_FAILURE_ONLY')
    source = read(STAGE/'source.zip')
    finite.require(sha(source) == r.OLD_SOURCE, 'F4R_ORIGINAL_SOURCE_ZIP_RETAINED')
    with zipfile.ZipFile(io.BytesIO(source)) as zipped:
        name = 'tools/okx_overnight/f_finish_f4_controller.py'
        control = zipped.read(name)
        tree = ast.parse(control)
        function = next(v for v in tree.body if isinstance(v, ast.FunctionDef) and v.name == '_execute')
        check = [v.lineno for v in ast.walk(function) if isinstance(v, ast.Call)
            and isinstance(v.func, ast.Attribute) and isinstance(v.func.value, ast.Name)
            and v.func.value.id == 'worker' and v.func.attr == 'registration']
        start = [v.lineno for v in ast.walk(function) if isinstance(v, ast.Call)
            and isinstance(v.func, ast.Name) and v.func.id == 'exclusive_json']
        finite.require(len(check) == 1 and start and check[0] < min(start),
                       'F4R_FROZEN_REGISTRATION_REFUSAL_BEFORE_HOST_START_INTENT')
    folder = STAGE/'canary'
    finite.require({v.name for v in folder.iterdir()} == {
        'registration.json', 'production-failure.json', 'wire', 'host-input-proof.json', 'request-plan.json'}
        and not list((folder/'wire').iterdir()), 'F4R_NO_HOST_INTENT_CREATE_RESULT_OR_TRANSPORT_EVIDENCE')
    name = reg['container_name']
    actual = subprocess.check_output(['sudo', '-n', 'docker', 'ps', '-a', '--no-trunc',
        '--filter', 'name=^/'+name+'$', '--format', '{{json .}}'], timeout=20)
    finite.require(actual.strip() == b'', 'F4R_ACTUAL_NO_MATCHING_OLD_MARKET_CONTAINER')
    return dict(schema='HMD_F4R_EXACT_PRECREATE_ZERO_MARKET_PROOF_V1',
        registration_sha256=sha(raw), failure_sha256=sha(failure), source_zip_sha256=sha(source),
        controller_member_sha256=sha(control), registration_check_line=check[0],
        first_host_intent_line=min(start), actual_container_query_sha256=sha(actual),
        queried_exact_name=name, matching_containers=0, host_start_intent_exists=False,
        transport_files=0, finite_token=r.OLD_FINITE, daily_token=r.OLD_SHARED,
        provider_requests=0, response_bytes=0, observed_ms=now_ms())


def begin():
    resource.setrlimit(resource.RLIMIT_CPU, (55, 60))
    finite.require(os.getuid() == os.geteuid() == 1000 and Path.cwd().resolve() == activation.REPO
        and os.environ.get('PRIMUS_HMD_F4R_APPROVED') == 'approved', 'F4R_EXPLICIT_BOBBY_OWNER_AUTHORITY')
    finite.require(r.FIRST*1000 <= now_ms() < (r.DEADLINE-180)*1000 and not ROOT.exists(),
                   'F4R_ONE_NEW_EXECUTION_ROOT_FIXED_CLOCK')
    card = read(activation.REPO/r.DOC)
    finite.require(sha(card) == r.PROPOSAL and subprocess.check_output(
        ['git', 'show', 'ba082fd:'+r.DOC], cwd=activation.REPO) == card, 'F4R_IMMUTABLE_APPROVED_COMMITTED_CARD')
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD']).decode().strip()
    for module in ('f4r_activation', 'f4r_authority', 'f4r_stop', 'n04_budget', 'f_finish_budget'):
        path = 'tools/okx_overnight/'+module+'.py'
        finite.require(subprocess.check_output(['git', 'show', head+':'+path]) == read(activation.REPO/path),
                       'F4R_CLOSEOUT_SOURCE_COMMITTED_BEFORE_ORIGINAL_DB_WRITES')
    source_pin = sha(read(activation.REPO/'tools/okx_overnight/f4r_authority.py'))
    host = activation.host()
    current = read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    previous = read(activation.RUN.parent/'20261117-F3X-v1/closeout-1/publication/proposed-manifest.json')
    bridge = read(activation.RUN/'f4-extra-verification-20261118-v1/manifest-change-reconciliation.json')
    comparison = manifest_bridge(current, previous, bridge)
    proof = precreate_proof()
    db = sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw', uri=True, isolation_level=None)
    try:
        before = finite.status(db, binding=r.BINDING, now_ms=now_ms())
        finite.require(before['pending'] == 1 and before['stop_reason'] is None, 'F4R_EXACT_OLD_PENDING_STATE')
        shared_before = daily.read_status(SHARED/'ledger.sqlite', binding=stop.SHARED_BINDING,
            policy_digest=stop.SHARED_POLICY, now_ms=now_ms())
        finite.require(shared_before['pending_reservations'] == 1 and shared_before['stop_reason'] is None,
                       'F4R_NO_FOREIGN_SHARED_PENDING_OR_STOP')
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md', card)
        exclusive_bytes(ROOT/'read-manifest.json', current)
        exclusive_json(ROOT/'manifest-bridge.json', comparison)
        exclusive_json(ROOT/'precreate-proof.json', proof)
        exclusive_json(ROOT/'closeout-intent.json', dict(source_commit=head, proposal_sha256=sha(card),
            first_epoch=r.FIRST, deadline_epoch=r.DEADLINE, owner_approval=r.OWNER,
            finite_before=before, shared_before=shared_before, host=host,
            source_preparation_minimum_debit=finite.costs(cpu_millis=60000, read_bytes=64*MIB, output_bytes=8*MIB)))
        result = r.install(db, proposal_raw=card, source_sha256=source_pin,
            precreate_proof_sha256=sha(read(ROOT/'precreate-proof.json')),
            manifest_bridge_sha256=sha(read(ROOT/'manifest-bridge.json')), now_ms=now_ms())
        exclusive_json(ROOT/'authority.json', result)
        old_row = stop.row_body(db, r.OLD_FINITE, shared=False)
        finite.require(old_row['gets'] == old_row['response'] == 0, 'F4R_RECHECK_OBSERVED_ZERO_NETWORK')
        finite.settle(db, binding=r.BINDING, token=r.OLD_FINITE,
            actual=dict(json.loads(old_row['reserved']), requests=0, response_bytes=0), outcome='BLOCKED',
            fault='PRECREATE_DECIMAL_REGISTRATION', now_ms=now_ms())
        exclusive_json(ROOT/'old-finite-closeout.json', stop.row_body(db, r.OLD_FINITE, shared=False))
        with daily.DailyLedger(SHARED/'ledger.sqlite', binding=stop.SHARED_BINDING,
                policy_digest=stop.SHARED_POLICY, now_ms=now_ms()) as shared:
            row = stop.row_body(shared.db, r.OLD_SHARED, shared=True)
            finite.require(row['state'] == 'PENDING' and row['item'] == r.OLD_SOURCE,
                           'F4R_RECHECK_EXACT_OLD_SHARED_HOLD')
            try:
                shared.settle(r.OLD_SHARED, actual=json.loads(row['reserved']), growth_bytes=0, now_ms=now_ms())
            except QualificationError as exc:
                finite.require(str(exc) == stop.STOP, 'F4R_ONLY_EXPECTED_RETAINED_CLOCK_STOP')
            else:raise finite.Refused('F4R_EXPECTED_REAL_ELAPSED_STOP_MUST_BE_RETAINED')
            exclusive_json(ROOT/'old-shared-closeout.json', stop.row_body(shared.db, r.OLD_SHARED, shared=True))
            acknowledgement = stop.append(shared.db, finite_db=db,
                precreate_proof_sha256=sha(read(ROOT/'precreate-proof.json')), now_ms=now_ms())
            exclusive_json(ROOT/'historical-stop-acknowledgement.json', acknowledgement)
            exclusive_json(ROOT/'shared-after-closeout.json', shared.report(now_ms=now_ms()))
        state = finite.status(db, binding=r.BINDING, now_ms=now_ms())
        finite.require(state['pending'] == 0 and state['stop_reason'] is None,
                       'F4R_CROSS_DB_CLOSEOUT_COMPLETE_BEFORE_PREP')
        finite.reserve(db, binding=r.BINDING, token=r.TOKEN, stage='F4', kind='PREP',
            source_sha=source_pin, budget=r.PREP, now_ms=now_ms(), temp_peak_bytes=512*MIB)
        exclusive_json(ROOT/'prep-reservation.json', dict(token=r.TOKEN, limits=r.PREP,
            conservative_source_work_floor_included=True, market_worker_started=False))
        exclusive_json(ROOT/'finite-after-prep.json', finite.status(db, binding=r.BINDING, now_ms=now_ms()))
    finally:db.close()
    print(json.dumps(dict(status='F4R_EXACT_OLD_CLOSEOUT_ACKNOWLEDGED_PREP_RESERVED_NOT_MARKET',
        root=str(ROOT), deadline_epoch=r.DEADLINE, provider_requests=0, manifest_changed=False)))


if __name__ == '__main__':
    finite.require(sys.argv[1:] == ['begin'], 'F4R_EXPLICIT_BEGIN_ONLY')
    begin()
