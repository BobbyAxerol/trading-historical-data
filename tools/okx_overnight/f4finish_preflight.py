"""Cheap necessary-reservation floor, BEFORE spending native start rights.

Not an actual CPU/disk measurement, full price, native qualification or ETA.
Only nonnegative fixed terms required by the unchanged source/card are used.
Missing native/core deltas are OMITTED, never declared zero-priced/qualified.
A known subset already exceeding a cap is sufficient to STOP, never to FIT.
"""
from tools.okx_overnight import f4finish_authority as authority
from tools.okx_overnight import f_finish_f4_whole_fit as original
from tools.okx_overnight import f4_production18_costs as old
from tools.okx_overnight import f4_production18_bounds as bounds
from tools.okx_overnight import f4_production18_phase as phase
from tools.okx_overnight import f_finish_f4_consumer as user
from tools.okx_overnight import f_finish_f4_cycle as cycle

MIB,GIB=1024**2,1024**3


def screen(*,policy=authority):
    authority=policy
    # These terms apply to BOTH original finite cycles, then original2x.
    # Do not call qualified_terms with fabricated PASS receipts to get them.
    finite_cpu=2*(old.millis(4*original.OLD_CPU)+old.millis(2*original.SHADOW_CPU)
        +old.millis(2*original.VENUE_CPU)+2*90000+2*30000+12*user.CPU*1000
        +2*(30000+30054)+30000+40000+15000+60000)
    finite_output=2*(2*cycle.CANDIDATE_BYTES+12*4*MIB+530*MIB)
    common_cpu=old.millis(original.OLD_CPU)+bounds.CAPS['assembly']['cpu_millis']\
        +bounds.CAPS['placement']['cpu_millis']+6*user.CPU*1000+30000+20000
    common_output=bounds.CAPS['assembly']['output_bytes']\
        +bounds.CAPS['placement']['output_bytes']+24*MIB+2*MIB+8*MIB
    pieces={
        'full_card_prep':dict(cpu_millis=getattr(authority,'PRICING_PREP',authority.PREP)['cpu_millis'],
            output_bytes=getattr(authority,'PRICING_PREP',authority.PREP)['output_bytes']),
        'two_finite_known_subset':dict(cpu_millis=finite_cpu,output_bytes=finite_output),
        'installed_venue_known_subset':dict(cpu_millis=2*(common_cpu+old.millis(original.OLD_CPU)
            +old.millis(phase.CAPS['daily_finalizer'][0])),
            output_bytes=2*(cycle.CANDIDATE_BYTES+common_output)),
        'installed_rest_known_subset':dict(cpu_millis=2*(common_cpu+old.millis(original.OLD_CPU)+120000),
            output_bytes=2*(cycle.CANDIDATE_BYTES+common_output)),
        'archive_idle_reserved_subset':dict(cpu_millis=140000,output_bytes=36*MIB),
        'closeout_reserved_subset':dict(cpu_millis=240000,output_bytes=128*MIB)}
    total={k:sum(v[k] for v in pieces.values()) for k in ('cpu_millis','output_bytes')}
    exceeded=[k for k in total if total[k]>authority.NEW[k]]
    return dict(schema='HMD_F4FINISH_NECESSARY_RESERVATION_FLOOR_V1',
        status='STOP_KNOWN_RESERVATION_FLOOR_EXCEEDS_CARD' if exceeded else 'UNKNOWN_NOT_FIT',
        pieces=pieces,known_reservation_floor=total,
        approved_new_caps={k:authority.NEW[k] for k in total},exceeded_fields=exceeded,
        omitted_nonnegative_terms=['fresh_native_venue_core_maxima','wire_response_output',
            'other_finite_metadata_output'],unknown_is_not_qualified_zero=True,
        measurement=False,actual_disk_growth=False,wall_eta_available=False,
        may_start_native=False,may_start_market=False,updater_commissioned=False)


def require_possible(*,policy=authority):
    from tools.okx_overnight.f_finish_budget import require
    value=screen(policy=policy)
    require(not value['exceeded_fields'],'F4FINISH_FIXED_RESERVATION_CAP_MISMATCH')
    return value
