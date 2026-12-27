"""Pure named-phase attribution; no IO, qualification, refunds or admission.

Do NOT divide an opaque whole-pipeline debit by two. Repeated source phases
are attributed separately; source-watermark work is canary-only, and timer
work is scheduled-only. Until finer host lifetimes are qualified, retain the
FULL placement/finalization envelope in EACH transaction. This intentionally
overprices those phases, never silently lowers a per-cycle safety margin.
"""
from copy import deepcopy
import hashlib
import json

from tools.okx_overnight import f_finish_f4_whole_fit as fit

SCHEMA='HMD_F4_NAMED_TRANSACTION_COSTS_V1'
MODES=('canary','scheduled')
REPEATED=('prep_and_matching_native','old_six_family_metadata',
    'venue_maximum_native','core_eight_roles_maximum_native',
    'rfq_64_pages_maximum_native','nitro_1m_daily_maximum_native',
    'full_old_shadow_hash_link','candidate_delta_and_growth',
    'three_environments_pre','three_environments_post')
CONSERVATIVE=('placement_acl_cas','ongoing_integration_finalization')


def build(*,terms,pins,watermark):
    fit._pins(pins)
    fit.require(type(watermark) is bool and type(terms) is dict
        and set(terms)==set(fit.REQUIRED),'F4_TX_EXACT_NAMED_SOURCE_MODEL')
    for term in terms.values():
        fit.require(type(term) is dict and set(term)=={'cost','qualified','evidence_sha256'}
            and term['qualified'] is True and type(term['cost']) is dict
            and set(term['cost'])==set(fit.FIELDS)
            and all(fit._integer(v) for v in term['cost'].values()),
            'F4_TX_ALL_FOURTEEN_COMPLETE_QUALIFIED_TERMS')
        fit.digest(term['evidence_sha256'])
    fit.require(all(v==0 for v in terms['prep_and_matching_native']['cost'].values()),
        'F4_TX_PREP_ALREADY_RETAINED_NOT_DIVIDED_INTO_MARKET')
    phases={mode:{} for mode in MODES}
    for name in REPEATED:
        # Original producer proves two source instances (four OLD scans;
        # six users = three per cycle). Round a measured half UP, never down.
        for mode in MODES:
            phases[mode][name]={k:(v+1)//2 for k,v in terms[name]['cost'].items()}
    for name in CONSERVATIVE:
        for mode in MODES:phases[mode][name]=dict(terms[name]['cost'])
    name='scheduled_wait_heartbeat_alert'
    phases['canary'][name]={k:0 for k in fit.FIELDS}
    phases['scheduled'][name]=dict(terms[name]['cost'])
    name='controller_kernel_backoff';kernel=terms[name]['cost']
    # Exact production host/wire fences, not guesses from a total debit.
    expected=dict(cpu_millis=40000+(10000 if watermark else 0),
        read_bytes=(64+(16 if watermark else 0))*1024**2,
        output_bytes=16*1024**2,requests=2*675,
        response_bytes=2*(64*(2*1024**2+1)+611*(128*1024+1)),
        wall_millis=2*1200000,temp_peak_bytes=16*1024**2)
    fit.require(kernel==expected,'F4_TX_EXACT_QUALIFIED_CONTROLLER_WIRE_WATERMARK_FENCES')
    extra=dict(cpu_millis=10000,read_bytes=16*1024**2) if watermark else {}
    for mode in MODES:
        phases[mode][name]={k:(v-extra.get(k,0))//2
            +(extra.get(k,0) if mode=='canary' else 0) for k,v in kernel.items()}
    cycles={mode:{k:2*sum(term[k] for term in phases[mode].values())
        for k in fit.FIELDS} for mode in MODES}
    total={k:sum(cycles[mode][k] for mode in MODES) for k in fit.FIELDS}
    floor={k:2*sum(term['cost'][k] for term in terms.values()) for k in fit.FIELDS}
    fit.require(all(total[k]>=floor[k] for k in fit.FIELDS),
        'F4_TX_ORIGINAL_TWO_MARGIN_PRICE_CANNOT_SHRINK')
    basis=hashlib.sha256(json.dumps(dict(terms=terms,pins=pins),sort_keys=True,
        separators=(',',':')).encode()).hexdigest()
    return dict(schema=SCHEMA,basis_sha256=basis,pins=dict(pins),watermark=watermark,
        uncertainty_multiplier=2,phase_bounds=deepcopy(phases),cycles=cycles,
        full_price=total,original_price_floor=floor,
        conservative_host_envelopes=list(CONSERVATIVE),
        source_authenticated=False,may_start_work=False,old_costs_reset=False)


def verify(contract,*,terms,pins,allow_manifest_successor=False):
    fit.require(type(contract) is dict and type(contract.get('watermark')) is bool,
        'F4_TX_EXPLICIT_CONTRACT_REQUIRED')
    fit.require(type(allow_manifest_successor) is bool,'F4_TX_EXPLICIT_MANIFEST_SUCCESSOR')
    basis=contract.get('pins')
    fit._pins(pins);fit._pins(basis)
    fit.require(set(basis)==set(pins) and all(basis[k]==pins[k]
        for k in pins if k!='manifest_sha256') and
        (allow_manifest_successor or basis['manifest_sha256']==pins['manifest_sha256']),
        'F4_TX_SAME_SOURCE_COST_BASIS_NOT_AN_EXTERNAL_REPIN')
    # Actual own-canary CAS authentication belongs to runtime's registration
    # and pre-execution physical-manifest/predecessor gates;
    # arithmetic alone NEVER authenticates a different live read manifest.
    expected=build(terms=terms,pins=basis,watermark=contract['watermark'])
    fit.require(contract==expected,'F4_TX_EXACT_RECOMPUTABLE_PHASE_ATTRIBUTION')
    return expected
