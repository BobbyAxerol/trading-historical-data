"""F4 operational contracts; no installer, scheduler, HTTP or admission grant.

Reuses the approved six N2 unit names/calendars and existing N04 worker sizes.
The control root is F4-specific but the accounting database is the ORIGINAL
F4 shared ledger, not a fresh N2 pool or a new daily pathname. Rendered units,
heartbeat freshness and hash-linked supplied JSON are never actual collection
or commissioning evidence. The admitted host controller independently collects
Docker/kernel/user/transport/settlement facts BEFORE installing these controls.
"""
import hashlib
from pathlib import PurePosixPath

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import n04_budget as daily, n2_services

CONTROL = '/etc/primus-hmd-volume/okx-f4-v1'
STATE = profile.CONTROL
LEDGER = STATE + '/f4-shared/ledger.sqlite'
HEARTBEAT_SCHEMA = 'HMD_F4_OPERATIONS_HEARTBEAT_V1'
DELIVERY_SCHEMA = 'HMD_F4_DISCORD_DELIVERY_V1'
PHASES = frozenset(('STARTING', 'WAITING_SLOT', 'RUNNING', 'PUBLISHED',
    'SCHEDULED_COMPLETE', 'PUBLISHED_WITH_SOURCE_GAPS',
    'SCHEDULED_COMPLETE_WITH_SOURCE_GAPS', 'STOPPED_BUDGET', 'STOPPED_ERROR'))
ALERTS = frozenset(('COMMISSIONING_TEST', 'HEARTBEAT_STALE', 'SOURCE_REVISION',
    'SOURCE_GAP', 'SOURCE_FAILURE', 'GLOBAL_BACKOFF', 'RESOURCE_STOP',
    'BUDGET_STOP', 'PUBLICATION_FAILURE', 'CONTROLLER_FAILURE'))
MAX_PROOF_BYTES = 4 * 1024**2
PUBLICATION = 'F4_ACTUAL_SIX_FAMILY_CYCLE_PUBLICATION_AND_THREE_ENV_PASS'


def heartbeat(*, activation, scope, source_sha256, cycle, mode, phase,
              manifest_sha256, observed_ms, last_progress_ms, requests,
              response_bytes, pending_rows, paused_series):
    """Bounded metadata only: no URL/path/free text, fake coverage or liveness."""
    for value in (activation, scope, source_sha256, cycle, manifest_sha256):
        daily.identifier(value)
    require(mode in n2_services.MODES and phase in PHASES,
        'F4_OPERATIONS_EXACT_MODE_AND_ACTIVITY')
    require(all(type(v) is int and 0 <= v <= 2**63-1 for v in (observed_ms,
        last_progress_ms, requests, response_bytes, pending_rows, paused_series))
        and last_progress_ms <= observed_ms,
        'F4_OPERATIONS_EXACT_CLOCKS_AND_COUNTS')
    return dict(schema=HEARTBEAT_SCHEMA, activation=activation, scope_sha256=scope,
        source_sha256=source_sha256, cycle=cycle, mode=mode, phase=phase,
        manifest_sha256=manifest_sha256, observed_ms=observed_ms,
        last_progress_ms=last_progress_ms, requests=requests,
        response_bytes=response_bytes, pending_rows=pending_rows,
        paused_series=paused_series, data_complete=False,
        process_liveness='REQUIRES_INDEPENDENT_ACTUAL_OBSERVATION',
        commissioned=False, permanent_updater=False)


def checked_heartbeat(value):
    require(type(value) is dict, 'F4_OPERATIONS_HEARTBEAT_DOCUMENT')
    fields = ('activation', 'scope_sha256', 'source_sha256', 'cycle', 'mode',
        'phase', 'manifest_sha256', 'observed_ms', 'last_progress_ms',
        'requests', 'response_bytes', 'pending_rows', 'paused_series')
    require(all(key in value for key in fields),
        'F4_OPERATIONS_ALL_EXPLICIT_HEARTBEAT_FIELDS')
    args = {key: value[key] for key in fields}
    args['scope'] = args.pop('scope_sha256')
    expected = heartbeat(**args)
    require(value == expected, 'F4_OPERATIONS_NO_EXTRA_SECRET_OR_GREEN_FIELDS')
    return expected


def scheduled_phase(*,historical_gaps=False):
    require(type(historical_gaps) is bool,'F4_OPERATIONS_EXPLICIT_GAP_PHASE_NOT_GREEN_WAIVER')
    return 'SCHEDULED_COMPLETE_WITH_SOURCE_GAPS' if historical_gaps else 'SCHEDULED_COMPLETE'


def assess(value, *, now_ms, maximum_age_ms=120000):
    """Freshness is operator progress only, never source/worker acceptance."""
    value = checked_heartbeat(value)
    require(type(now_ms) is int and now_ms >= 0
        and type(maximum_age_ms) is int and 0 < maximum_age_ms <= 900000,
        'F4_OPERATIONS_BOUNDED_FRESHNESS_CLOCK')
    age = now_ms - value['observed_ms']
    status = ('FUTURE_CLOCK_BLOCKED' if age < 0 else
        'STALE_HEARTBEAT' if age > maximum_age_ms else
        'STOPPED_RETAINED' if value['phase'].startswith('STOPPED_') else
        'FRESH_PROGRESS_NOT_LIVENESS_OR_DATA_ACCEPTANCE')
    return dict(status=status, age_ms=age, phase=value['phase'],
        process_liveness='REQUIRES_INDEPENDENT_ACTUAL_OBSERVATION',
        data_complete=False, commissioned=False, permanent_updater=False)


def discord_payload(value, *, reason):
    """Safe no-mention payload for the existing protected Discord transport.

    This function never reads the secret or sends a message. Call the existing
    b0_discord_monitor transport under its qualified runtime/secret/IO envelope;
    its actual successful response is needed before recording DELIVERED.
    """
    value = checked_heartbeat(value)
    require(type(reason) is str and reason in ALERTS,
        'F4_OPERATIONS_FIXED_ALERT_CODE_NOT_SECRET_OR_URL')
    text = ('[Primus HMD][OKX F4] ' + reason + '; mode=' + value['mode']
        + '; phase=' + value['phase'] + '; cycle=' + value['cycle'][:12]
        + '; pending_rows=' + str(value['pending_rows'])
        + '; paused_series=' + str(value['paused_series'])
        + '; observed_ms=' + str(value['observed_ms']))
    if value['phase'].endswith('_WITH_SOURCE_GAPS'):
        text+='; source_history_complete=false; historical_gap=SOURCE_UNRESOLVED; inspect_public_coverage=true'
    return dict(content=text, allowed_mentions=dict(parse=[]))


def descriptors():
    """Exactly six source descriptors; never write/enable/extend unit names.

    Frozen control.py must independently verify the accepted certificate and
    actual root controls, ordinary build slot, same ledger/growth baseline,
    watchdog, request plan and resources before spawning a bounded worker.
    RestrictAddressFamilies=AF_UNIX is for the LOCAL foreman only. Public GET
    and Discord delivery need the separately qualified worker transport, not a
    widened root-controller network profile or a source-code bind mount.
    """
    files = {}
    for mode in n2_services.MODES:
        service = n2_services.service(mode).replace(n2_services.CONTROL, CONTROL)
        service = service.replace(n2_services.STATE, STATE).replace(
            'Description=Primus HMD N2 bounded ', 'Description=Primus HMD F4 bounded ')
        files['/etc/systemd/system/' + n2_services.name(mode) + '.service'] = service
        files['/etc/systemd/system/' + n2_services.name(mode) + '.timer'] = n2_services.timer(mode)
    return dict(status='SOURCE_DESCRIPTORS_NOT_INSTALLED_OR_ENABLED', files=files,
        root_controls_directory=CONTROL, runtime_state_directory=STATE,
        original_shared_ledger_path=LEDGER, persistent_file_count=6,
        additional_persistent_slice_files=0,
        worker_profiles={mode: n2_services.worker_profile(mode) for mode in n2_services.MODES},
        shared_daily_caps=dict(daily.CAPS), shared_growth_cap_bytes=daily.GROWTH_CAP,
        minimum_shared_get_spacing_ms=1010,
        requires_actual_commissioning_before_activation=True,
        actual_collection_attested=False, commissioned=False, permanent_updater=False)


def _proof(documents, pin):
    daily.identifier(pin)
    raw = documents.get(pin)
    require(type(raw) is bytes and 0 < len(raw) <= MAX_PROOF_BYTES
        and hashlib.sha256(raw).hexdigest() == pin,
        'F4_OPERATIONS_ACTUAL_PROOF_BYTES_REQUIRED_NOT_HASH_SHAPED_CLAIM')
    value = strict_json(raw)
    require(type(value) is dict, 'F4_OPERATIONS_PROOF_OBJECT')
    return value


def commissioning_bindings(frozen, *, documents):
    """Validate content bindings, NEVER authenticate actual collection.

    `documents` is an already charged, bounded exact-digest -> bytes map from
    retained original proofs, not a filesystem loader or supplied-green gate.
    The actual host controller MUST independently authenticate all underlying
    native/kernel, three-env pre/post, actual scheduled trigger, Discord HTTP
    and final dual-ledger settlement facts. The returned non-None dict cannot
    be used as ongoing.Admission's authenticate callback (which requires None
    only after independently verified physical proof).
    """
    require(type(frozen) is ongoing.Certificate and type(documents) is dict
        and 1 <= len(documents) <= 64
        and sum(len(raw) for raw in documents.values() if type(raw) is bytes) <= 16*1024**2,
        'F4_OPERATIONS_BOUNDED_ORIGINAL_CERTIFICATE_AND_PROOFS')
    body = frozen.document()
    ongoing.certificate(frozen.raw, expected_sha256=frozen.sha256,
        activation=body['activation'], scope=body['scope_sha256'],
        source_sha256=body['source_sha256'])
    identity = body['ledger_identity']
    require(identity['path'] == LEDGER
        and str(PurePosixPath(identity['path'])) == identity['path'],
        'F4_OPERATIONS_SAME_ORIGINAL_F4_LEDGER_NOT_NEW_N2_OR_DAY_POOL')
    required = {body[key] for key in ('growth_baseline_sha256',
        'commissioning_sha256', 'host_profile_sha256', 'finite_settlement_sha256')}
    for dataset in body['datasets']:
        required.update(dataset[key] for key in ongoing.PROOFS)
    require(set(documents) == required, 'F4_OPERATIONS_EXACT_COMPLETE_PROOF_GRAPH_NO_ORPHANS')
    checked = {pin: _proof(documents, pin) for pin in required}
    global_pins = {}
    for key in ('canary_sha256', 'scheduled_cycle_sha256', 'heartbeat_sha256', 'alert_sha256'):
        values = {row[key] for row in body['datasets']}
        require(len(values) == 1, 'F4_OPERATIONS_ONE_SHARED_SIX_FAMILY_COMMISSION')
        global_pins[key] = values.pop()
    canary = checked[global_pins['canary_sha256']]
    scheduled = checked[global_pins['scheduled_cycle_sha256']]
    for mode, cycle in (('canary', canary), ('scheduled', scheduled)):
        require(cycle.get('status') == PUBLICATION and cycle.get('mode') == mode
            and cycle.get('source_zip_sha256') == body['source_sha256']
            and cycle.get('original_native_source_cycle_authenticated') is True
            and cycle.get('actual_three_environments_pre_and_post_passed') is True
            and cycle.get('consumer_released') is True
            and cycle.get('updater_commissioned') is False
            and cycle.get('shared_work_settlement_required') is True
            and cycle.get('whole_f4_settlement_required') is True,
            'F4_OPERATIONS_BOTH_ORIGINAL_CYCLE_PUBLICATIONS_NOT_OLD_CANARY_OR_A1')
        for key in ('cycle', 'container_id', 'previous_manifest_sha256', 'manifest_sha256'):
            daily.identifier(cycle.get(key))
    require(canary['cycle'] != scheduled['cycle']
        and canary['container_id'] != scheduled['container_id']
        and scheduled['previous_manifest_sha256'] == canary['manifest_sha256'],
        'F4_OPERATIONS_DISTINCT_SCHEDULED_CYCLE_AND_EXACT_OWN_CAS_CHAIN')
    beat = checked_heartbeat(checked[global_pins['heartbeat_sha256']])
    require(beat['activation'] == body['activation']
        and beat['scope_sha256'] == body['scope_sha256']
        and beat['source_sha256'] == body['source_sha256']
        and beat['cycle'] == scheduled['cycle']
        and beat['manifest_sha256'] == scheduled['manifest_sha256']
        and beat['phase'] in {scheduled_phase(),scheduled_phase(historical_gaps=True)}
        and beat['pending_rows'] == beat['paused_series'] == 0
        and beat['observed_ms'] <= body['qualified_at_ms'],
        'F4_OPERATIONS_ORIGINAL_SCHEDULED_HEARTBEAT_NO_PENDING_OR_FOREIGN_SCOPE')
    alert = checked[global_pins['alert_sha256']]
    require(alert == dict(schema=DELIVERY_SCHEMA, status='DELIVERED',
        provider='discord-webhook', reason='COMMISSIONING_TEST',
        heartbeat_sha256=global_pins['heartbeat_sha256'],
        source_sha256=body['source_sha256'], cycle=scheduled['cycle'],
        payload_sha256=hashlib.sha256(encoded(discord_payload(beat,
            reason='COMMISSIONING_TEST'))).hexdigest()),
        'F4_OPERATIONS_EXACT_SECRET_FREE_DELIVERY_BINDING_NOT_A_GREEN_STRING')
    return dict(status='CONTENT_BINDINGS_ONLY_REQUIRES_ACTUAL_HOST_AUTHENTICATION',
        certificate_sha256=frozen.sha256, proof_count=len(checked),
        source_sha256=body['source_sha256'], manifest_sha256=scheduled['manifest_sha256'],
        original_shared_ledger_path=LEDGER, proof_sha256=sorted(required),
        actual_collection_attested=False, actual_scheduled_trigger_attested=False,
        actual_discord_delivery_attested=False, actual_dual_settlement_attested=False,
        commissioned=False, permanent_updater=False)
