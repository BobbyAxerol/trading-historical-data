"""Fresh matching density -> original14 terms/margin/all-mode whole pricing."""
from tools.okx_overnight import f4full_authority as authority, f4full_measure as density
from tools.okx_overnight import f4_production18_costs as old, f4_production18 as packet
from tools.okx_overnight import f4finish_fit as fit, f4finish_pricing as pricing
from tools.okx_overnight.f_finish_budget import costs, require

MIB,GIB=1024**2,1024**3


def recovery_policies():
    from tools.okx_overnight import f4fastpath,f4mirror,f4cpu,f4cpuclock,f4cpuclock_repair,f4binding_continuation,f4exact,f4disk,f4metadata,f4closeout28,f4reentry
    from tools.okx_overnight import f4rewindow,f4bootstrap_night,f4calendar_window,f4single_successor,f4binding_repair,f4replacement,f4utc_authority,f4cache_authority,f4cache_prefreeze,f4dated_authority,f4dated_recovery
    return (f4rewindow,f4bootstrap_night,f4calendar_window,f4single_successor,f4binding_repair,f4replacement,f4utc_authority,f4cache_authority,f4cache_prefreeze,f4dated_authority,f4dated_recovery,f4fastpath,f4mirror,f4cpu,f4cpuclock,f4cpuclock_repair,f4binding_continuation,f4exact,f4disk,f4metadata,f4closeout28,f4reentry)


def build(config,*,policy=authority):
    from tools.okx_overnight import f4receipt_authority as receipt
    from tools.okx_overnight import f4pin_authority as pin_authority
    from tools.okx_overnight import f4gap_authority as gap_authority
    from tools.okx_overnight import f4fit_authority
    from tools.okx_overnight import f4guard_authority
    from tools.okx_overnight import f4ack_authority
    from tools.okx_overnight import f4name_authority
    from tools.okx_overnight import f4verified_v2_authority
    from tools.okx_overnight import f4guard_cost_authority
    from tools.okx_overnight import f4union_authority
    from tools.okx_overnight import f4commission_authority
    from tools.okx_overnight import f4pinjoin_authority
    from tools.okx_overnight import f4clock_authority,f4reschedule_authority,f4prep_closeout,f4producer_contract
    recovery=recovery_policies()
    require(policy in (authority,receipt,pin_authority,gap_authority,f4fit_authority,f4guard_authority,f4ack_authority,f4name_authority,f4verified_v2_authority,f4guard_cost_authority,f4union_authority,f4commission_authority,f4pinjoin_authority,f4clock_authority,f4reschedule_authority,f4prep_closeout,f4producer_contract,*recovery),'F4FULL_ONLY_EXACT_CARD_PRICING')
    if policy in recovery:
        import os
        from tools.okx_overnight import f4r_context
        require(policy.selected() and f4r_context.authority_module(os.environ.get(f4r_context.KEY)) is policy,
            'F4FULL_EXACT_EXPLICIT_RECOVERY_PRICING')
    commissioning=(f4commission_authority,f4pinjoin_authority,f4clock_authority,f4reschedule_authority,f4prep_closeout,f4producer_contract,*recovery)
    if policy in (f4pinjoin_authority,f4clock_authority,f4reschedule_authority,f4prep_closeout,f4producer_contract):
        require(policy.selected(),'F4PINJOIN_PRICING_ONLY_EXPLICIT_CONTEXT')
    selected=policy
    proof=old.Proofs();records,pin,_=old._native(proof,config)
    from tools.okx_overnight.f4r_authority import OLD_MANIFEST
    original,_=old._old(proof,OLD_MANIFEST)
    measurement_pin=density.require_pair(config)
    from tools.okx_overnight import f4r_context
    from tools.okx_overnight.f4_production18_runtime import uses_utc_contract
    split_utc=uses_utc_contract(config)
    require(not split_utc or packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS,
        'F4FULL_UTC_ONLY_QUALIFIED_SEPARATE_CYCLE_CONTEXT')
    finite_cost=old.build(config,include_transactions=split_utc)
    require(finite_cost['pins']['matching_full_density_sha256']==measurement_pin
        and finite_cost['status']=='QUALIFIED_COSTS_NOT_ADMISSION'
        and len(finite_cost['terms'])==14
        and all(v['qualified'] and all(type(x) is int and x>=0 for x in v['cost'].values())
            for v in finite_cost['terms'].values()),'F4FULL_FRESH_DENSITY_JOINS_ALL_FOURTEEN_TERMS')
    finite_price={k:2*sum(v['cost'][k] for v in finite_cost['terms'].values()) for k in fit.FIELDS}
    if split_utc:finite_price=dict(finite_cost['transactions']['full_price'])
    modes=pricing.mode_prices(records,pin,original,**(
        dict(old_scan_bound=density.qualified_old_bound(config),context_name=packet.CONTEXT['name']) if selected in (f4union_authority,*commissioning) else {}))
    # FULL PREP is retained even when correction starts remain unused. The
    # conditional maximum already includes native parent and all four density
    # parent envelopes, precreate and the finite source/control reserve.
    from tools.okx_overnight import f4r_context as context
    native_max=(7 if packet.CONTEXT and packet.CONTEXT['name']==context.GAP_ARGV_NAME else
        6 if packet.CONTEXT and packet.CONTEXT['name']==context.GAP_PIN_NAME else 4)
    upper=(dict(selected.PRICING_PREP) if selected in (f4producer_contract,*recovery) else
        dict(selected.PREP) if selected in (f4guard_authority,f4ack_authority,f4name_authority,f4verified_v2_authority,f4guard_cost_authority,f4union_authority,f4commission_authority,f4pinjoin_authority,f4clock_authority,f4reschedule_authority,f4prep_closeout) else
        costs(cpu_millis=2000000,read_bytes=32*GIB,output_bytes=GIB,
        requests=20,response_bytes=16*MIB) if selected is f4fit_authority else
        costs(cpu_millis=2*315000+2*330000+10000+300000,
        read_bytes=32*GIB,output_bytes=GIB) if selected is receipt else
        costs(cpu_millis=native_max*315000+4*330000+10000+650000,
            read_bytes=(native_max*2+4*12+8)*GIB,output_bytes=2*GIB))
    prep_cap=getattr(selected,'PRICING_PREP',selected.PREP) if selected in (f4producer_contract,*recovery) else selected.PREP
    require(all(upper[k]<=prep_cap[k] for k in upper),'F4FULL_MAX_ALL_PREP_STARTS_AND_CONTROL_FIT')
    from tools.okx_overnight.a1_meter import allocation
    if selected in recovery:
        from tools.okx_overnight import f4r_context
        roots=(selected.prep_roots() if selected in recovery[1:] else
            (f4r_context.CONTROL/selected.OLD_ROOT_NAME,f4r_context.CONTROL/selected.BASE_ROOT,
                f4r_context.CONTROL/(selected.BASE_ROOT+'-corrective')))
        retained_output=sum(allocation(root)['output_bytes'] for root in roots if root.exists())
    else:retained_output=allocation(packet.ROOT)['output_bytes']
    require(retained_output+32*MIB<=prep_cap['output_bytes'],
        'F4FULL_ACTUAL_ALL_RETAINED_PREP_OUTPUT_AND_CLOSEOUT')
    finalization=pricing.price(dict(cpu_millis=120000,read_bytes=GIB,output_bytes=64*MIB,
        wall_millis=600000,temp_peak_bytes=128*MIB))
    if selected is f4fit_authority:
        require(all(finite_price[k]<=v for k,v in costs(cpu_millis=8000000,
            read_bytes=190*GIB,output_bytes=6*GIB,requests=2700,response_bytes=GIB).items()),
            'F4FIT_FINITE_REALLOCATION_NOT_A_PRICE_DISCOUNT')
        installed={k:finalization[k]+sum(v['transaction'][k] for v in modes.values()) for k in costs()}
        require(all(installed[k]<=v for k,v in costs(cpu_millis=6000000,read_bytes=160*GIB,
            output_bytes=6*GIB,requests=410,response_bytes=512*MIB).items()),'F4FIT_INSTALLED_REALLOCATION_CAP')
    if selected in commissioning:
        from tools.okx_overnight import f4utc_authority,f4cache_authority,f4cache_prefreeze,f4dated_authority,f4dated_recovery
        component=(selected.FINITE_COMPONENT if selected in (f4utc_authority,f4cache_authority,f4cache_prefreeze,f4dated_authority,f4dated_recovery,*recovery[12:]) else
            costs(cpu_millis=5000000,read_bytes=88*GIB,output_bytes=7*GIB//2,requests=2700,response_bytes=GIB))
        require(all(finite_price[k]<=v for k,v in component.items()),
            'F4COMMISSION_FINITE_APPROVED_COMPONENT')
        installed={k:finalization[k]+sum(v['transaction'][k] for v in modes.values()) for k in costs()}
        require(all(installed[k]<=v for k,v in costs(cpu_millis=4900000,read_bytes=100*GIB,
            output_bytes=6*GIB,requests=410,response_bytes=512*MIB).items()),
            'F4COMMISSION_INSTALLED_APPROVED_COMPONENT')
    result=dict(finite_cost=finite_cost,finite_price=finite_price,modes=modes,
        prep_debit=dict(getattr(selected,'PRICING_PREP',selected.PREP)),finalization=finalization,
        measurement_sha256=measurement_pin,measured_prep_plus_reserves=upper,
        measurement_basis='INDEPENDENT_MATCHING_DOCKER_RECEIPTS_FULL_PREP_CONSERVATIVELY_DEBITED')
    if split_utc:result['transactions']=finite_cost['transactions']
    return result
