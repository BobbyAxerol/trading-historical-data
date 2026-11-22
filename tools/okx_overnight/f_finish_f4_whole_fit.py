"""Pure whole-remaining F4 costing; no IO, authentication or admission.

The host authenticates each pinned receipt and scope against actual evidence.
Unknown costs stay UNKNOWN: an observed old shadow or a generated maximum
venue window is not a measured controller, RFQ maximum or complete pipeline.
All terms are inclusive of the canary AND genuinely scheduled second cycle.
"""
from copy import deepcopy
from decimal import Decimal, ROUND_CEILING

from tools.okx_overnight.f_finish_budget import costs, digest, require

SCHEMA = 'HMD_OKX_F4_WHOLE_REMAINING_COST_V1'
FIELDS = ('cpu_millis', 'read_bytes', 'output_bytes', 'requests',
    'response_bytes', 'wall_millis', 'temp_peak_bytes')
REQUIRED = (
    'prep_and_matching_native', 'old_six_family_metadata', 'venue_maximum_native',
    'core_eight_roles_maximum_native', 'rfq_64_pages_maximum_native',
    'nitro_1m_daily_maximum_native', 'full_old_shadow_hash_link',
    'candidate_delta_and_growth', 'three_environments_pre', 'placement_acl_cas',
    'three_environments_post', 'controller_kernel_backoff',
    'scheduled_wait_heartbeat_alert', 'ongoing_integration_finalization')
PINS = ('source_sha256', 'manifest_sha256', 'old_density_sha256',
    'old_shadow_sha256', 'maximum_venue_sha256')
FULL_PINS = PINS + ('matching_full_density_sha256',)
SCOPE = dict(cycles=2, physical_venue_tails=541, native_venue_plans=556,
    minute_series=5, metrics_series=5, daily_series=531, core_roles=8,
    rfq_pages_per_cycle=64, nitro_cadences=['1m', '1Dutc'],
    installed_environments=3, installed_probe_phases=['pre', 'post'])
# Inclusive frozen OLD-density cost, not a tiny substitute or a new execution.
OLD_CPU = Decimal('92.677285')
OLD_READ = 3528086653
# The host freezes each original plan, then Cycle.run independently re-freezes
# it inside the actual worker. Both operations occur in EACH of two cycles.
# Two old scans total would silently omit the worker-side verification.
OLD_FREEZES = 4
SHADOW_CPU = Decimal('129.946601')  # Independent actual systemd manager CPU.
SHADOW_READ = 3518580945
VENUE_CPU = Decimal('63.76831778799969')


def _integer(value):
    return type(value) is int and 0 <= value <= 2**63-1


def _millis(seconds):
    return int((seconds * 1000).to_integral_value(rounding=ROUND_CEILING))


def documented_subset(*, pins):
    """Known two-cycle components plus explicit missing terms, NEVER a fit.

    CPU/read of full OLD metadata and full OLD hash/link are retained. New
    delta growth is separately unpriced. RFQ samples (1600x2 and 4x128 legs)
    do not qualify all allowed 64-page capture/16-MiB selected-stage shapes.
    Receipt SHA syntax is checked; the caller must authenticate their bytes.
    """
    _pins(pins)
    result = {name: dict(cost={key: None for key in FIELDS},
        qualified=False, evidence_sha256=None) for name in REQUIRED}
    for name, cpu, read, pin in (
            ('old_six_family_metadata', OLD_CPU, OLD_READ, 'old_density_sha256'),
            ('full_old_shadow_hash_link', SHADOW_CPU, SHADOW_READ, 'old_shadow_sha256'),
            ('venue_maximum_native', VENUE_CPU, None, 'maximum_venue_sha256')):
        repeats = OLD_FREEZES if name == 'old_six_family_metadata' else 2
        result[name]['cost'].update(cpu_millis=_millis(repeats*cpu),
            read_bytes=None if read is None else repeats*read, requests=0,
            response_bytes=0)
        result[name]['evidence_sha256'] = pins[pin]
    # Venue cost above measures native normalization, not its public GETs.
    # Transport, retries, wire bytes and spacing belong to the unpriced
    # controller_kernel_backoff term; do not invent zero provider costs there.
    return result


def _pins(pins):
    require(type(pins) is dict and set(pins) in (set(PINS),set(FULL_PINS)), 'F4_FIT_EXACT_PINS')
    for value in pins.values():
        digest(value)


def screen(*, terms, pins, scope, f4_remaining, whole_remaining,
        daily_remaining, available_wall_millis, temp_cap_bytes):
    """All costs include both cycles; retain a fixed 2x uncertainty margin.

    Remainings are authenticated disjoint current ledger headrooms AFTER
    pending prep debits, not original cap snapshots. One UTC-day envelope is
    required conservatively; rollover is not a new quota for pending work.
    Even FIT is arithmetic only, not actual source/profile qualification or
    permission to reserve, launch, CAS, install or enable a timer.
    """
    _pins(pins)
    require(type(scope) is dict and scope == SCOPE,
        'F4_FIT_ORIGINAL_SIX_FAMILY_TWO_CYCLE_THREE_ENV_SCOPE')
    require(type(terms) is dict and set(terms) == set(REQUIRED),
        'F4_FIT_EVERY_REMAINING_PIPELINE_TERM_REQUIRED')
    require(_integer(available_wall_millis) and _integer(temp_cap_bytes),
        'F4_FIT_EXACT_WALL_AND_TEMP_HEADROOM')
    remaining = {}
    for name, value in (('finite_f4', f4_remaining), ('whole_f', whole_remaining)):
        require(type(value) is dict and set(value) == set(costs()),
            'F4_FIT_EXACT_CURRENT_LEDGER_HEADROOM')
        remaining[name] = costs(**value)
    # The original shared day has SIX dimensions, unlike the five-field
    # finite ledger. Missing wall is not unlimited time or a zero-cost term.
    require(type(daily_remaining) is dict
        and set(daily_remaining)==set(costs())|{'wall_millis'}
        and _integer(daily_remaining['wall_millis']),
        'F4_FIT_EXPLICIT_SHARED_DAY_WALL_HEADROOM_REQUIRED')
    remaining['shared_day']=dict(costs(**{k:daily_remaining[k] for k in costs()}),
        wall_millis=daily_remaining['wall_millis'])
    totals = {key: 0 for key in FIELDS}
    unknown, unqualified = [], []
    for name in REQUIRED:
        term = terms[name]
        require(type(term) is dict and set(term) == {
            'cost', 'qualified', 'evidence_sha256'} and type(term['qualified']) is bool
            and type(term['cost']) is dict and set(term['cost']) == set(FIELDS),
            'F4_FIT_EXACT_NAMED_INCLUSIVE_COST_TERM')
        evidence = term['evidence_sha256']
        if evidence is not None:
            digest(evidence)
        require(not term['qualified'] or evidence is not None,
            'F4_FIT_QUALIFIED_COST_REQUIRES_PINNED_PROOF')
        if not term['qualified']:
            unqualified.append(name)
        for field, value in term['cost'].items():
            require(value is None or _integer(value), 'F4_FIT_UNKNOWN_OR_NONNEGATIVE_INTEGER')
            if value is None:
                unknown.append(name + '.' + field)
            elif field == 'temp_peak_bytes':
                # With retained generations, a sequential max could hide old
                # scratch. Sum per-term upper bounds until lifetime is proved.
                totals[field] += value
            else:
                totals[field] += value
    # No reversion to tiny OLD indices or the obsolete unmeasured 30s shadow.
    for name, cpu, read in (('old_six_family_metadata', OLD_CPU, OLD_READ),
            ('full_old_shadow_hash_link', SHADOW_CPU, SHADOW_READ),
            ('venue_maximum_native', VENUE_CPU, None)):
        term = terms[name]
        original_pin = pins[{
            'old_six_family_metadata': 'old_density_sha256',
            'full_old_shadow_hash_link': 'old_shadow_sha256',
            'venue_maximum_native': 'maximum_venue_sha256'}[name]]
        # The producer authenticates BOTH the historical receipt and the
        # current full-density pair before calling this pure helper. Current
        # qualified OLD uses that pair's pin and its unchanged 240s/6GiB
        # forward bound, not a substituted historical pin or a tiny fixture.
        # Keep the historical pin independently present, and require the
        # larger four-freeze bound in every dimension on this exact branch.
        current_old = (name == 'old_six_family_metadata'
            and 'matching_full_density_sha256' in pins
            and term['evidence_sha256'] == pins['matching_full_density_sha256'])
        if current_old:
            require(term['cost']['cpu_millis'] is not None
                and term['cost']['cpu_millis'] >= OLD_FREEZES*240000
                and term['cost']['read_bytes'] is not None
                and term['cost']['read_bytes'] >= OLD_FREEZES*6*1024**3
                and term['cost']['wall_millis'] is not None
                and term['cost']['wall_millis'] >= OLD_FREEZES*240000,
                'F4_FIT_CURRENT_MATCHING_OLD_FULL_FORWARD_BOUND_REQUIRED')
        else:
            require(term['evidence_sha256'] == original_pin,
                'F4_FIT_ORIGINAL_MEASUREMENT_PIN_REQUIRED')
        repeats = OLD_FREEZES if name == 'old_six_family_metadata' else 2
        require(term['cost']['cpu_millis'] is not None
            and term['cost']['cpu_millis'] >= _millis(repeats*cpu),
            'F4_FIT_ORIGINAL_TWO_CYCLE_CPU_COST_CANNOT_SHRINK')
        if read is not None:
            require(term['cost']['read_bytes'] is not None
                and term['cost']['read_bytes'] >= repeats*read,
                'F4_FIT_ORIGINAL_TWO_CYCLE_READ_COST_CANNOT_SHRINK')
    # Fixed margin applies also to controller/waits/reserves, no CPU-cap divisor.
    priced = {key: 2*value for key, value in totals.items()}
    exceeded = [name + '.' + key for name, headroom in remaining.items()
        for key, cap in headroom.items() if priced[key] > cap]
    if priced['wall_millis'] > available_wall_millis:
        exceeded.append('deadline.wall_millis')
    if priced['temp_peak_bytes'] > temp_cap_bytes:
        exceeded.append('scratch.temp_peak_bytes')
    status = ('STOP_PRICED_SUBSET_EXCEEDS_CAP' if exceeded else
        'STOP_UNPRICED_OR_UNQUALIFIED' if unknown or unqualified else
        'ARITHMETIC_FIT_NOT_ADMISSION')
    return dict(schema=SCHEMA, status=status, pins=dict(pins), scope=deepcopy(scope),
        terms=deepcopy(terms),
        uncertainty_multiplier=2, priced_subset_with_margin=priced,
        total_cost_known=not unknown, unknown_cost_fields=sorted(unknown),
        unqualified_terms=sorted(unqualified), exceeded_fields=sorted(exceeded),
        remaining=remaining, available_wall_millis=available_wall_millis,
        temp_cap_bytes=temp_cap_bytes, old_costs_reset=False,
        inputs_authenticated_by_this_helper=False, worker_admitted=False,
        consumer_released=False, updater_commissioned=False)


report = screen


def require_fit(result):
    """Recompute the complete report, never trust a supplied FIT status alone.

    Caller still authenticates exact frozen pins and refreshes ALL remaining
    ledgers/deadline before invoking report/this helper. No IO is performed.
    """
    require(type(result) is dict and result.get('schema') == SCHEMA,
        'F4_FIT_EXACT_ARITHMETIC_REPORT_REQUIRED')
    try:
        remaining = result['remaining']
        actual = screen(terms=result['terms'], pins=result['pins'],
            scope=result['scope'], f4_remaining=remaining['finite_f4'],
            whole_remaining=remaining['whole_f'], daily_remaining=remaining['shared_day'],
            available_wall_millis=result['available_wall_millis'],
            temp_cap_bytes=result['temp_cap_bytes'])
    except (KeyError, TypeError):
        require(False, 'F4_FIT_INCOMPLETE_OR_MALFORMED_REPORT')
    require(result == actual and actual['status'] == 'ARITHMETIC_FIT_NOT_ADMISSION',
        'F4_FIT_COMPLETE_QUALIFIED_TWO_MARGIN_CURRENT_HEADROOM_REQUIRED')
