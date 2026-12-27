"""F4 retained predecessor and CURRENT public-input readiness, not commissioning.

Read only, explicit physical roots and immutable pins. No provider, ledger
creation, installer, manifest writer, timer or worker launch. In particular,
an old candidate's false publication flags are not rewritten to attest F3Y.
Existing actual-user/terminal receipts are authenticated independently.
"""
from contextlib import closing
from dataclasses import asdict
import hashlib
import json
from pathlib import Path

from collectors.okx.venue_bars import Instrument, RATIO_FIELDS, require
from collectors.okx.venue_journal import encoded
from loaders.okx_liquidity import _path
from tools.okx_overnight import f_finish_f4_public as public
from tools.okx_overnight.f_finish_f4_ongoing import ELIGIBLE
from tools.okx_overnight.f_finish_f4_venue import next_window
from tools.okx_overnight.f_finish_f4_worker import pinned

MIB = 1024**2
MANIFEST = 'de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86'
F3Y_AUDIT = '5f7d5824d4b79aca593864c3a2f6e7a058e12b7df1930f4bdfde830f8206dfb7'
ENVIRONMENTS = frozenset(('bobby/.venv', 'bobby/.venv-hmd-reader', 'thanhvuong/.venv'))
VENUES = (('minute', 'okx_ohlcv_1m_v1'),
          ('open_interest', 'okx_futures_metrics_5m_v1'),
          ('daily', 'okx_daily_universe_v1'))


def predecessor(root, *, guard, charge):
    """Authenticate the completed historical gate, NOT its expired run quota.

    Caller still authenticates original F authority, actual native/F2 ancestry,
    current host/profile, remaining ALL-ledger fit and exclusive admission.
    This function deliberately imposes no current-time F3Y deadline check:
    a completed certificate does not expire or authorize another F3Y start.
    """
    root = Path(root)
    guard();raw = pinned(root/'terminal-audit.json', F3Y_AUDIT, 4*MIB)
    charge('read_bytes', len(raw));audit = json.loads(raw)
    require(audit.get('status') == 'F3Y_ACTUAL_TERMINAL_INSTALLED_ENV_PASS'
        and audit.get('manifest_sha256') == MANIFEST
        and set(audit.get('installed_queries', {})) == ENVIRONMENTS
        and set(audit.get('locks', {})) == {'bobby', 'thanhvuong'}
        and audit.get('controller') == dict(MainPID='0', Result='success',
            ExecMainStatus='0', ActiveState='inactive', SubState='dead')
        and audit.get('finished_epoch', float('inf')) < audit.get('deadline_epoch', 0),
        'F4_GENUINE_COMPLETED_F3Y_NOT_CANDIDATE_OR_NEW_F3Y_AUTHORITY')
    require(all(audit.get(k) == 0 for k in
        ('new_manifest_writes', 'reinstalls', 'provider_requests', 'raw_deleted')),
        'F4_EXACT_ENVIRONMENT_ONLY_PREDECESSOR')
    refs = audit['receipt_sha256']
    require(type(refs) is dict and 1 <= len(refs) <= 64
        and 'certification-completion.json' in refs,
        'F4_BOUNDED_ORIGINAL_F3Y_RECEIPTS')
    for name, digest in refs.items():
        guard();path = _path(root, name);body = pinned(path, digest, 2*MIB)
        charge('read_bytes', len(body))
    completion_raw = pinned(root/'certification-completion.json',
        refs['certification-completion.json'], MIB)
    charge('read_bytes', len(completion_raw));completion = json.loads(completion_raw)
    require(completion.get('status') == 'F3Y_INSTALLED_ENV_CERTIFICATION_PASS'
        and completion.get('failure') is None
        and completion.get('installed_default_readers_qualified') is True
        and completion.get('automatic_retry') is False
        and set(completion.get('actual_installed_environments', [])) == ENVIRONMENTS
        and set(completion.get('actual_lock_users', [])) == {'bobby', 'thanhvuong'},
        'F4_ACTUAL_COMPLETED_INSTALLED_AND_LOCK_GATES')
    for user, lock in audit['locks'].items():
        require(lock.get('passed') is True and lock.get('uv_exit') == 0
            and lock.get('configs_unchanged') is True
            and lock.get('dependency_inventories_unchanged') is True,
            'F4_ACTUAL_LOCK_AND_DEPENDENCY_PRESERVATION')
    for environment, query in audit['installed_queries'].items():
        require(query.get('status') == 'ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL'
            and query.get('import_source') == 'INSTALLED_SITE_PACKAGES'
            and query.get('actual_native_acl_denials') is environment.startswith('thanhvuong/')
            and query.get('replay', {}).get('cursor_resumed') is True
            and query.get('replay', {}).get('cursor_query_mismatch_rejected') is True,
            'F4_ACTUAL_INSTALLED_READERS_AND_PRIVATE_STATE_DENIALS')
    guard()
    return dict(status='F4_RETAINED_F3Y_AUTHENTICATED_NOT_COMMISSIONING',
        audit_sha256=F3Y_AUDIT, manifest_sha256=MANIFEST,
        environments=sorted(ENVIRONMENTS), original_failure_rewritten=False,
        f3y_restart_authorized=False, commissioning_authorized=False)


def release_manifest(storage, *, guard, charge, manifest_sha256=MANIFEST):
    """Pin only the six released eligible datasets; never admit failed A1."""
    guard();root = Path(storage)
    require(root.resolve() == root, 'F4_CURRENT_INPUT_PHYSICAL_STORAGE')
    raw = pinned(root/'_primus_metadata/release_manifest.json', manifest_sha256, 4*MIB)
    charge('read_bytes', len(raw));body = json.loads(raw)
    values = body.get('datasets')
    require(body.get('status') == 'pass' and type(values) is list
        and 0 < len(values) <= 128 and all(type(v) is dict for v in values),
        'F4_CURRENT_ACCEPTED_RELEASE_NOT_DRAFT')
    ids = [v.get('dataset_id') for v in values]
    require(len(ids) == len(set(ids)) and ELIGIBLE <= set(ids),
        'F4_ALL_SIX_EXISTING_RELEASED_SCOPES_REQUIRED')
    selected = {v['dataset_id']: v for v in values if v['dataset_id'] in ELIGIBLE}
    descriptors = {}
    for dataset, value in selected.items():
        guard();ref = value['release_index_reference']
        require(type(ref) is dict and {'path', 'sha256'} <= set(ref)
            and ref['path'].startswith('crypto/okx/'), 'F4_CURRENT_PUBLIC_ONLY_DESCRIPTOR')
        raw = pinned(_path(root, ref['path']), ref['sha256'], 4*MIB)
        charge('read_bytes', len(raw));descriptors[dataset] = json.loads(raw)
    guard()
    return selected, descriptors


def window_plan(frontier, *, now_ms):
    """One bounded older-first window, not a max-observed or full-history claim."""
    frontier.validate()
    # One new daily bar plus its overlap. This is required by existing
    # all-six-preset membership extension, not multi-day daily catch-up.
    window = next_window(frontier, now_ms=now_ms,
        count=2 if frontier.kind == 'daily' else None)
    return None if window is None else window.document()


def venue_inventory(storage, *, guard, charge, manifest_sha256=MANIFEST):
    """Authenticate the full immutable scope without decoding all 541 tails.

    last_ms is ONLY a scheduling hint here. A selected series still passes
    venue_inputs and the original SDK/physical certificate before any GET.
    """
    import sqlite3
    root=Path(storage)
    entries,descriptors=release_manifest(root,guard=guard,charge=charge,
        manifest_sha256=manifest_sha256)
    result=[]
    for kind,dataset in VENUES:
        ref=descriptors[dataset]['index'];path=_path(root,ref['path'])
        from tools.okx_overnight.f_finish_f4_index import hash_file
        _,before=hash_file(path,expected_size=ref['bytes'],expected_sha=ref['sha256'],
            maximum=256*MIB,guard=guard,charge=charge)
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
            db.execute('PRAGMA query_only=ON');db.execute('PRAGMA cache_size=-4096')
            rows=db.execute('SELECT market,instrument,kind,interval,base,quote,expiry_ms,last_ms '
                'FROM series ORDER BY market,instrument,kind,interval LIMIT 1001').fetchall()
        require(0<len(rows)<=1000,'F4RM_COMPLETE_VENUE_METADATA_SCOPE_CAP')
        from tools.okx_overnight.f_finish_f4_index import signature
        require(signature(path.stat(follow_symlinks=False))==before,
            'F4RM_INVENTORY_PIN_CHANGED_DURING_ENUMERATION')
        for market,identity,source_kind,interval,base,quote,expiry,last in rows:
            inst=Instrument(identity,market,base,quote,expiry);inst.validate()
            require(source_kind==('metrics' if kind=='open_interest' else 'bars')
                and interval==('5m' if kind=='open_interest' else '1Dutc' if kind=='daily' else '1m')
                and type(last) is int and last>0,'F4RM_ORIGINAL_VENUE_SCOPE_AND_HINT_ONLY')
            result.append(dict(dataset_id=dataset,kind=kind,instrument=identity,
                last_ms=last,expiry_ms=expiry))
        guard()
    require(len({(v['dataset_id'],v['instrument']) for v in result})==len(result),
        'F4RM_NO_DUPLICATE_VENUE_INVENTORY')
    return result


def venue_inputs(storage, *, now_ms, guard, charge, emit, manifest_sha256=MANIFEST,
                 selected_series=None,metrics_bootstrap_proof=None):
    """Actually re-read EVERY released venue tail once per native series.

    All four metrics certificates reuse the SAME original physical SDK read.
    Seven maximum product-reader contexts hash indexes once per profile, not
    once per symbol. One <=5-row tail survives at a time. Certificates/windows
    are small metadata only; no payload month/universe is materialized.
    """
    require(type(now_ms) is int and now_ms > 0 and callable(emit),
        'F4_PUBLIC_INPUT_FIXED_CLOCK_AND_REPORTER')
    from tools.okx_overnight.f4rm_rotation import VENUE_SERIES_LIMIT
    require(selected_series is None or type(selected_series) is list
        and len(selected_series)<=VENUE_SERIES_LIMIT and len({tuple(v) for v in selected_series})==len(selected_series)
        and all(type(v) is list and len(v)==2 and v[0] in {d for _,d in VENUES}
            and type(v[1]) is str for v in selected_series),'F4RM_BOUNDED_EXACT_VENUE_SELECTION')
    wanted=None if selected_series is None else {tuple(v) for v in selected_series}
    found=set();output = [];counts = {};physical_reads = 0
    with public.CycleReaders(storage, manifest_sha256=manifest_sha256,
            guard=guard, charge=charge) as context:
        for kind, dataset in VENUES:
            entry = next(v for v in context.entries if v['dataset_id'] == dataset)
            ref = entry['release_index_reference']
            descriptor = json.loads(pinned(_path(context.root, ref['path']), ref['sha256'], MIB))
            charge('read_bytes', len(encoded(descriptor)))
            index = descriptor['index'];path = _path(context.root, index['path'])
            require(type(index['bytes']) is int and 0 < index['bytes'] <= 256*MIB,
                'F4_PUBLIC_INPUT_BOUND_EXISTING_IMMUTABLE_INDEX')
            # The original SDK authenticates this exact index before _db().
            # The initial metadata handle below is additionally fenced by its
            # descriptor pin and a full bounded SHA, never by the max time.
            from loaders.okx_liquidity import _sha
            index_identity = public._identity(path)
            charge('read_bytes', index['bytes']);guard()
            require(path.stat().st_size == index['bytes']
                and _sha(path, maximum=256*MIB) == index['sha256'],
                'F4_CURRENT_INPUT_INDEX_SHA_AND_SIZE')
            import sqlite3
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
                db.execute('PRAGMA query_only=ON');db.execute('PRAGMA cache_size=-4096')
                series = db.execute('SELECT market,instrument,kind,interval,base,quote,expiry_ms '
                    'FROM series ORDER BY market,instrument,kind,interval LIMIT 1001').fetchall()
            require(public._identity(path) == index_identity,
                'F4_CURRENT_INPUT_INDEX_CHANGED_DURING_INVENTORY')
            require(0 < len(series) <= 1000, 'F4_PUBLIC_INPUT_RELEASED_SERIES_CAP')
            counts[dataset] = len(series)
            for market, identity, source_kind, interval, base, quote, expiry in series:
                guard();require(source_kind == ('metrics' if kind == 'open_interest' else 'bars')
                    and interval == ('5m' if kind == 'open_interest' else '1Dutc' if kind == 'daily' else '1m'),
                    'F4_RELEASED_SERIES_ORIGINAL_KIND_AND_GRID')
                inst = Instrument(identity, market, base, quote, expiry);inst.validate()
                if wanted is not None and (dataset,identity) not in wanted:continue
                found.add((dataset,identity))
                value = public.probe(context.root, kind, inst, manifest_sha256=manifest_sha256,
                    guard=guard, charge=charge, context=context)
                physical_reads += 1;certificate = value['certificate']
                kinds = ('open_interest', *RATIO_FIELDS) if kind == 'open_interest' else (kind,)
                records = []
                for native_kind in kinds:
                    frontier, proof = public._certificate(native_kind, inst,
                        certificate['series_summary'], value['rows'],
                        snapshot=certificate['snapshot_sha256'], index=certificate['index'],
                        witness=value['physical'])
                    if metrics_bootstrap_proof is not None and kind=='open_interest':
                        from tools.okx_overnight.f4gap_bootstrap import from_proof
                        from tools.okx_overnight.f_finish_f4_venue import Window
                        # The window stays frozen to the original probe.
                        # A typed bootstrap ALWAYS requires20 fresh source
                        # proofs inside its admitted market transaction.
                        spec=from_proof(metrics_bootstrap_proof,frontier,now_ms=now_ms,require_fresh=False)
                        proposal=Window(frontier,spec.start_ms,spec.end_ms,spec).document()
                    else:proposal = window_plan(frontier, now_ms=now_ms)
                    records.append(dict(frontier=asdict(frontier), certificate=proof, window=proposal,
                        state='NO_NEW_CLOSED_BUCKET_OR_EXPIRED' if proposal is None else 'BOUNDED_WINDOW_PROPOSED'))
                output.extend(records)
                require(len(output) <= 4096, 'F4_PUBLIC_INPUT_COMBINED_FROZEN_PLAN_BOUND')
                emit(dict(dataset_id=dataset, instrument=identity, completed_physical_tails=physical_reads,
                    planned_native_series=len(output), accepted_frontier_advanced=False))
            context.check()
        context.check()
    require(wanted is None or found==wanted,'F4RM_SELECTED_SERIES_MUST_EXIST_IN_ORIGINAL_RELEASE')
    return dict(status='F4_ACTUAL_CURRENT_VENUE_TAILS_NOT_COMMISSIONING',
        series_counts=counts, physical_sdk_tails=physical_reads, native_plans=output,
        failed_a1_admitted=False, full_history_certified=False,
        provider_requests=0, consumer_released=False, frontier_advanced=False)
