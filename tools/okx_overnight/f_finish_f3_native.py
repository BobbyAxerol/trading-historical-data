"""F3 full-period reference/policy/held/replay pipeline, not a launcher.

Reuse the public readers and independent native auditors. Callback fixtures
test protocol only; an actual pinned worker, exact installed wheel, original
hashes, resource settlement and both real users remain controller gates.
"""
from pathlib import Path

from collectors.okx.venue_bars import require
from collectors.okx.native_selection_acceptance import DAY,MINUTE,stamp,audit_held_result
from tools.okx_overnight.f_finish_f3_inventory import CORE,BOOK

START=1791158400000
END=START+30*DAY
MIDNIGHT=START+DAY
MIDNIGHT_ID='ETH-USD-261009-2050-C'


def period_result(value):
    require(type(value) is dict and value.get('status')==
        'FULL30_NATIVE_WINDOWS_AND120_READER_VIEWS_CHECKED_NOT_H07_COMPLETION'
        and value.get('start_ms')==START and value.get('end_ms')==END
        and value.get('days')==30 and value.get('reference_minutes')==43200
        and value.get('actual_reader_views')==120 and value.get('member_days')==23910
        and value.get('reference_snapshot_id')==CORE and value.get('book_snapshot_id')==BOOK
        and value.get('cross_day_presence_oracle') is True
        and value.get('book_payload_route_used') is False
        and value.get('full_h07_accepted') is False and value.get('consumer_released') is False,
        'F3_FULL_ORIGINAL_30DAY_POLICY_AND_PUBLIC_READER_BINDING')
    days=value.get('day_reports')
    require(type(days) is list and len(days)==30,'F3_ALL30_DAY_REPORTS_NO_TRUNCATION')
    members=0
    for i,day in enumerate(days):
        a=START+i*DAY
        require(day.get('start_ms')==a and day.get('end_ms')==a+DAY
            and day.get('reference_minutes')==1440
            and day.get('reference_snapshot_id')==CORE and day.get('book_snapshot_id')==BOOK
            and day.get('cross_day_presence_oracle') is True
            and day.get('book_payload_route_used') is False
            and type(day.get('member_days_in_current_partition')) is int
            and day['member_days_in_current_partition']>0
            and [v.get('as_of_ms') for v in day.get('reader_comparisons',[])]
                ==[a,a+480*MINUTE,a+720*MINUTE,a+1439*MINUTE],
            'F3_EXACT_DAY_ORDER_PINS_AND_FOUR_CAUSAL_VIEWS')
        members+=day['member_days_in_current_partition']
    require(members==value['member_days'],'F3_ALL30_MEMBER_DAY_CONSERVATION')
    return value


def held_result(value,day):
    require(type(value) is dict and value.get('day_ms')==day
        and value.get('start_ms')==day+12*3600000
        and value.get('end_ms')==min(day+26*3600000,END)
        and value.get('full_h07_accepted') is False,'F3_EXACT_FULL_PERIOD_HELD_SAMPLE')
    ids=value.get('instruments');proofs=value.get('proofs');independent=value.get('independent_inventory')
    require(type(ids) is list and len(ids)==len(set(ids))==2
        and type(proofs) is list and type(independent) is list
        and len(proofs)==len(independent)==2,'F3_TWO_REAL_INSIDE_OUTSIDE_AND_INDEPENDENT_HELD_PROOFS')
    for i,(proof,expected) in enumerate(zip(proofs,independent)):
        require(proof.get('instrument')==expected.get('instrument')==ids[i]
            and proof.get('start_ms')==value['start_ms'] and proof.get('end_ms')==value['end_ms']
            and proof.get('source_days')==expected.get('source_days')
                ==(value['end_ms']-1)//DAY-value['start_ms']//DAY+1
            and proof.get('entry_eligible') is (i==0) and proof.get('held_pin') is True
            and proof.get('forced_close') is expected.get('forced_close') is False
            and proof.get('payload_rehashed') is expected.get('payload_rehashed') is False
            and type(expected.get('bootstrap_preroll_days')) is int
            and expected['bootstrap_preroll_days']>=0,
            'F3_HELD_CANNOT_DROP_BAND_EXIT_OR_INVENT_BOOTSTRAP_FRESHNESS')
    return value


def suite(*,reference,period,held,midnight,replay,guard,emit):
    require(all(callable(v) for v in (reference,period,held,midnight,replay,guard,emit)),
        'F3_REQUIRED_PIPELINE_CALLBACKS')
    guard();index=reference()
    require(index.get('rows')==53282 and index.get('reference_snapshot_sha256')==CORE
        and index.get('book_snapshot_sha256')==BOOK
        and len(index.get('intervals',[]))==2 and len(index.get('negative_coverage_probes',[]))==3
        and index.get('continuous_between_intervals') is False
        and index.get('book_coverage_proven') is False
        and index.get('consumer_released') is False,'F3_ALL_REFERENCE_ROWS_TWO_DISJOINT_GRIDS')
    guard();policy=period_result(period());held_reports=[];requests=None
    for i in range(30):
        guard();value=held_result(held(START+i*DAY),START+i*DAY)
        if i==0:requests=value.get('payload_requests')
        held_reports.append(value);emit(dict(kind='held',day=i+1,total=30))
    guard();cross=midnight()
    require(cross.get('instrument')==MIDNIGHT_ID and cross.get('start_ms')==MIDNIGHT
        and cross.get('end_ms')==MIDNIGHT+MINUTE and cross.get('source_days')==1
        and cross.get('bootstrap_preroll_days')==cross.get('independent_bootstrap_preroll_days')==1
        and cross.get('held_pin') is True and cross.get('entry_eligible') is False
        and cross.get('forced_close') is False and cross.get('payload_rehashed') is False,
        'F3_REAL_MIDNIGHT_HELD_PAST_BOOTSTRAP_NOT_TODAY_OR_FUTURE')
    require(type(requests) is list and len(requests)==3
        and [v.get('instrument') for v in requests]==
            [*held_reports[0]['instruments'],held_reports[0]['instruments'][1]],
        'F3_EXACT_INSIDE_OUTSIDE_CROSSDAY_PAYLOAD_WITNESSES')
    payload=[]
    for case in requests:
        require(set(case)=={'instrument','start_ms','end_ms'}
            and type(case['start_ms']) is type(case['end_ms']) is int
            and START<=case['start_ms']<case['end_ms']<=END
            and case['end_ms']-case['start_ms']<=MINUTE,'F3_BOUNDED_NONTRUNCATED_PAYLOAD_REQUEST')
        guard();value=replay(case)
        require(all(value.get(k)==v for k,v in case.items())
            and type(value.get('rows')) is int and 1<=value['rows']<=64
            and value.get('cursor_exact') is value.get('cursor_query_mismatch_rejected') is True
            and value.get('observed_bbo_matches') is True and value.get('bounded_batch_bytes')==65536
            and value.get('quantity_unit')=='CONTRACTS' and value.get('price_ccy')=='ETH'
            and value.get('economic_conversion') is value.get('venue_sequence_continuity') is False
            and value.get('source_time_semantics')=='ARCHIVE_PUSH_TIME',
            'F3_REPLAY_EXACT_CURSOR_NATIVE_QUANTITY_AND_OBSERVED_BBO')
        payload.append(value)
    guard()
    return dict(status='F3_REFERENCE_POLICY_HELD_REPLAY_CANDIDATE_NOT_EXECUTION_ATTESTATION',
        reference=index,period=policy,held=held_reports,midnight_held=cross,payload=payload,
        reference_snapshot_sha256=CORE,book_snapshot_sha256=BOOK,held_pairs=30,
        historical_factor_vintages=False,continuous_executable_quotes_proven=False,
        actual_kernel_attested=False,actual_two_user_gate=False,full_h07_accepted=False,
        consumer_released=False,network_requests=0,raw_deleted=0)


def audit_public(root,*,guard,emit,reference_report=None):
    """Actual adapters only; caller admits/attests the frozen finite worker.

    The independent compact oracle ingests at most30 immutable day indexes;
    future metadata never supplies an as-of bootstrap. Its own timestamps/
    adjacency checks reject that independently of the production reader.
    Native book payload hashes are enabled on EVERY replay construction.
    """
    from collectors.okx import native_period_acceptance as audit
    from collectors.okx.native_presence_acceptance import NativePresenceOracle,audit_released_presence_day
    from loaders.okx_options import HistoricalOptionChain
    from tools.okx_overnight.f_finish_f3_reference import audit_public_reference
    from tools.okx_overnight.h07_native_worker import payload_cases
    require(isinstance(root,Path) and root.is_absolute() and root.resolve()==root,
        'F3_PHYSICAL_PUBLIC_STORAGE_ROOT')
    oracle=NativePresenceOracle(reference_pin=CORE,book_pin=BOOK,guard=guard)
    for at in range(START,END,DAY):
        guard();audit_released_presence_day(root,oracle=oracle,start_ms=at,end_ms=at+DAY,
            reference_pin=CORE,book_pin=BOOK,guard=guard,compare=False)
    def held(day):
        report,chosen=audit.held_case(root,day_ms=day,reference_pin=CORE,book_pin=BOOK,guard=guard)
        report['independent_inventory']=[oracle.held_preflight(instrument=name,
            start_ms=report['start_ms'],end_ms=report['end_ms']) for name in report['instruments']]
        if day==START:report['payload_requests']=payload_cases(root,report,chosen,guard=guard)
        return report
    def midnight():
        guard();expected=oracle.held_preflight(instrument=MIDNIGHT_ID,start_ms=MIDNIGHT,end_ms=MIDNIGHT+MINUTE)
        value=HistoricalOptionChain(storage_root=root).select_asof(venue='OKX',underlying='ETH',
            settlement_scope='coin',as_of=stamp(MIDNIGHT),held_instruments=[MIDNIGHT_ID],
            hold_end=stamp(MIDNIGHT+MINUTE),reference_snapshot_id=CORE,book_snapshot_id=BOOK,check_val=True)
        proof=audit_held_result(value,instrument=MIDNIGHT_ID,start_ms=MIDNIGHT,
            end_ms=MIDNIGHT+MINUTE,reference_pin=CORE,book_pin=BOOK)
        return dict(proof,bootstrap_preroll_days=value['held_coverage'][MIDNIGHT_ID]['bootstrap_preroll_days'],
            independent_bootstrap_preroll_days=expected['bootstrap_preroll_days'])
    return suite(reference=lambda:(audit_public_reference(root,guard=guard)
            if reference_report is None else reference_report),
        period=lambda:audit.audit_released_period(root,start_ms=START,end_ms=END,
            reference_pin=CORE,book_pin=BOOK,guard=guard,emit=emit),held=held,midnight=midnight,
        replay=lambda case:audit.replay_witness(root,book_pin=BOOK,guard=guard,**case),guard=guard,emit=emit)
