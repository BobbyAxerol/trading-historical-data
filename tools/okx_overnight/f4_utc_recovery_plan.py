"""PROPOSAL arithmetic only. No authority install, IO or execution entrypoint.

Prices include all preparation/corrections already performed for this source
repair. Old five holds and the consumed20-GET renewal are NEVER refunded.
This module cannot grant an extra hold, source renewal, native or market start.
"""
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.f4prep_closeout_control import action

MIB,GIB=1024**2,1024**3
PREP=f.costs(cpu_millis=3800000,read_bytes=64*GIB,output_bytes=2*GIB,
    requests=20,response_bytes=16*MIB)
PREP_END=1795651200  # 26Nov00:00UTC =26Nov07:00VN, proposed absolute cutoff.
HARD_END=1795935908  # UNCHANGED29Nov07:05:08UTC =29Nov14:05:08VN.
FINITE_COMPONENT=f.costs(cpu_millis=5300000,read_bytes=88*GIB,
    output_bytes=9*GIB//2,requests=2700,response_bytes=GIB)
START_CAPS=dict(native=27,matching=22,create=10,containers=62)
ACTIONS={
    'source_and_regression':action(600,4*GIB,128*MIB,3600),
    'bootstrap':action(100,GIB,32*MIB,180),
    'freeze120':action(60,256*MIB,16*MIB,180),
    'native120':action(315,5*GIB//2,128*MIB,660),
    'freeze121':action(60,256*MIB,16*MIB,180),
    'native121':action(315,5*GIB//2,128*MIB,660),
    'finite_matching':action(630,16*GIB+64*MIB,392*MIB,900),
    'ongoing_matching':action(930,24*GIB+64*MIB,392*MIB,1200),
    'create_no_start':action(20,128*MIB,4*MIB,60),
    'calendar':action(60,GIB,32*MIB,180),
    'renewal_config':action(60,512*MIB,16*MIB,180),
    'one_new_renewal':action(100,64*MIB,32*MIB,300),
    'whole_prepare':action(60,2*GIB,64*MIB,180),
    'memory_wait':action(30,128*MIB,8*MIB,1800),
    'metadata_handoffs':action(10,80*MIB,80*MIB,50),
    'closeout':action(300,2*GIB,64*MIB,900)}


def plan():
    totals={k:sum(v[k] for v in ACTIONS.values())
        for k in ('cpu_millis','read_bytes','output_bytes')}
    f.require(all(totals[k]<=PREP[k] for k in totals),'F4_UTC_ALL_PREP_ACTIONS_FIT')
    return dict(status='PROPOSED_NOT_AUTHORIZED',prep_cap=dict(PREP),
        actions={k:dict(v) for k,v in ACTIONS.items()},full_posted_upper=totals,
        full_wall_upper_seconds=sum(v['wall_seconds'] for v in ACTIONS.values()),
        prep_end_epoch=PREP_END,hard_end_epoch=HARD_END,
        actual_starts_still_required=dict(native=2,matching=2,create=1,
            finite_market=2,natural_modes=3),cumulative_start_caps=dict(START_CAPS),
        nonnetwork_cap_addition={k:PREP[k] for k in
            ('cpu_millis','read_bytes','output_bytes')},
        new_renewal_allocation=dict(requests=20,response_bytes=16*MIB),
        global_network_caps_unchanged=True,old_costs_reset=False,
        may_install_authority=False,may_start_work=False)


def whole_remaining(*,finite_price,modes,finalization):
    """Full new PREP + BOTH cycles + all three natural modes + closeout."""
    f.require(set(modes)=={'venue','eth-rest','eth-archive'},'F4_UTC_ALL_MODES_REQUIRED')
    for value in (finite_price,finalization,*modes.values()):
        f.require(all(type(value.get(k)) is int and value[k]>=0 for k in PREP),
            'F4_UTC_COMPLETE_PRICES_REQUIRED')
    return {k:PREP[k]+finite_price[k]+finalization[k]+sum(v[k] for v in modes.values())
        for k in PREP}


def complete_quote(*,retained_prep,finite_price,modes,finalization):
    """Separate fresh headroom need from the quote retaining ALL old PREP."""
    old=f.costs(**retained_prep)
    additional=whole_remaining(finite_price=finite_price,modes=modes,finalization=finalization)
    return dict(additional=additional,
        full_preserved_quote={k:old[k]+additional[k] for k in old},
        old_prep_retained=old,old_costs_reset=False)


def proposed_caps(parent):
    """Explicit proposal, not effective ledger caps. Global GET caps unchanged."""
    non=('cpu_millis','read_bytes','output_bytes')
    def add(cap):return {k:v+(PREP[k] if k in non else 0) for k,v in cap.items()}
    new=add(parent.NEW);new['requests']+=PREP['requests']
    cumulative=add(parent.CAPS)
    cumulative['requests']=parent.RETAINED['requests']+new['requests']
    inclusive=add(parent.INCLUSIVE)
    f.require(new['requests']<=inclusive['requests'],
        'F4_UTC_RENEWAL_MUST_FIT_EXISTING_NETWORK_ENVELOPE')
    return dict(new_inclusive=new,cumulative=cumulative,inclusive=inclusive,
        finite=add(parent.FINITE_CAPS),whole=add(parent.WHOLE_CAPS),
        stage=[v+PREP[k] for k,v in zip(non,parent.STAGE_CAP)],
        composite_prep={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP})
