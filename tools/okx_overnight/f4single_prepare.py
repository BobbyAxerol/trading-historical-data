"""Single successor admission; unchanged pipeline, exact five-hold accounting.

The original bootstrap adapter and its historical qualification stay unchanged.
Composite renewal counter is60; three consumed20 counters stay separate rows.
"""
import json
import time
from tools.okx_overnight.f4_production18_control import NATIVE
from tools.okx_overnight.f4_production18_control import (
    require,CONTEXT,f4r_context,normal_slot,resource,packet,qualified_source,
    sha,read,runtime,fit,ongoing,encoded,STAGE,DEADLINE,ROOT,native_profile_paths,
    daily,SHARED,now_ms,headrooms,exclusive_json,exclusive_bytes,finite,MIB,GIB,
    work_limits,n2_services,recovery,admission_snapshot)


def prepare():
    """Close original PREP once and reserve ONE WORKER only after whole FIT."""
    require(not CONTEXT or CONTEXT['name'] not in f4r_context.OFFLINE_CONTEXTS,
        'F4GUARD_OFFLINE_CONTEXT_HAS_NO_MARKET_AUTHORITY')
    normal_slot()
    from tools.okx_overnight.f4single_chain import limit
    limit(60)
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS):
        from tools.okx_overnight.f4_host_profile import enforce
        enforce()
    authority,state=packet.authority();packet.activation.host()
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        from tools.okx_overnight.f4finish_preflight import require_possible
        require_possible(policy=f4r_context.authority_module(CONTEXT['name']))
    cfg=qualified_source()
    if CONTEXT and CONTEXT['name'] in (*f4r_context.M5_CONTEXTS,*f4r_context.NOW_CONTEXTS):
        from tools.okx_overnight.f4_m5_precreate import require_pass
        require_pass(cfg['source_zip_sha256'])
    require(sha(read(runtime.STORAGE/'_primus_metadata/release_manifest.json'))==packet.MANIFEST,
        'F4_CONTROL_ORIGINAL_EXPLICIT_MANIFEST_NO_REPIN')
    scope=sha(encoded(dict(schema='HMD_F4_ORIGINAL_SIX_FAMILY_PRODUCTION_SCOPE_V1',
        scope=fit.SCOPE,datasets=sorted(ongoing.ELIGIBLE),failed_a1_excluded=True)))
    config=dict(schema='HMD_F4_PRODUCTION_CONFIG_20261118_V1',
        activation_binding=authority['binding'],scope_sha256=scope,
        first_preparation_epoch=runtime.FIRST,deadline_epoch=DEADLINE,
        finite_token=runtime.WORKER_TOKEN,source_zip_sha256=cfg['source_zip_sha256'],
        source_path=str(STAGE/'source.zip'),manifest_sha256=packet.MANIFEST,
        native_profiles=native_profile_paths(ROOT))
    if CONTEXT and CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        if CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
            from tools.okx_overnight.f4fit_renewal import authenticate as authenticate_probe
            from tools.okx_overnight.f4commission_control import settle_shared_preparation
        elif CONTEXT['name']==f4r_context.FIT_NAME:
            from tools.okx_overnight.f4fit_renewal import authenticate as authenticate_probe
            from tools.okx_overnight.f4fit_control import settle_shared_preparation
        else:
            from tools.okx_overnight.f4gap_runtime import authenticate_probe,settle_shared_preparation
        config['source_gap_probe_proof']=authenticate_probe(now_ms=now_ms(),revalidate_before_capture=True)
        with daily.DailyLedger(SHARED/'ledger.sqlite',binding=runtime.dual.binding(
                config['activation_binding'],config['scope_sha256']),
                policy_digest=runtime.dual.policy(config['scope_sha256']),now_ms=now_ms()) as shared:
            settle_shared_preparation(shared)
    # Source-only structural join must precede closing PREP/reserving WORKER;
    # successful native fixtures alone do not exercise concrete runtime names.
    for mode in ('canary','scheduled'):runtime.precreate_shape(config,mode)
    from tools.okx_overnight import f4_production18_costs as costing
    split_utc=bool(CONTEXT and CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS)
    if split_utc:config['utc_transaction_contract_version']=1
    costs=costing.build(config,include_transactions=split_utc)
    costing.authenticate_pins(config,costs['pins'])
    # Preserve even a refusal, but never create a new stage/day or market hold
    # to turn unknown terms into executable authority.
    exclusive_json(ROOT/'whole-cost-observation-pair700.json',costs)
    f4,whole=headrooms(authority,state)
    report=fit.screen(terms=costs['terms'],pins=costs['pins'],scope=fit.SCOPE,
        f4_remaining=f4,whole_remaining=whole,
        **admission_snapshot(costs,config),temp_cap_bytes=4*GIB)
    exclusive_json(ROOT/'whole-fit-before-admission-pair700.json',report);fit.require_fit(report)
    finish_cost=None
    if CONTEXT and CONTEXT['name'] in f4r_context.FULL_CONTEXTS:
        from tools.okx_overnight import f4finish_pricing,f4finish_fit
        policy=f4r_context.authority_module(CONTEXT['name'])
        finish_cost=f4finish_pricing.build(config,policy=policy)
        complete=f4finish_fit.screen(finite_cycles=finish_cost['finite_price'],modes=finish_cost['modes'],
            prep=finish_cost['prep_debit'],finalization=finish_cost['finalization'],now_ms=now_ms(),authority=policy)
        exclusive_json(ROOT/'finish-qualified-prices.json',finish_cost)
        exclusive_json(ROOT/'complete-pipeline-and-mode-fit.json',complete)
        f4finish_fit.require_fit(complete,authority=policy)
        if CONTEXT['name'] in f4r_context.COMPLETE_CONTEXTS:
            from tools.okx_overnight import f4complete_preflight,f4r_stop
            shared_now=daily.read_status(SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
                policy_digest=f4r_stop.SHARED_POLICY,now_ms=now_ms())
            require(shared_now['pending_reservations']==0 and shared_now['stop_reason'] is None,
                'F4COMPLETE_FRESH_SHARED_BEFORE_STAGE2')
            packed=f4complete_preflight.calendar_fit(finish_cost,now_ms=now_ms(),
                charged=shared_now['charged'],prep_wall_millis=180000,policy=policy)
            exclusive_json(ROOT/'fresh-complete-calendar-fit.json',packed)
    elif CONTEXT:
        from tools.okx_overnight import f4r_fit
        complete=f4r_fit.screen(report['priced_subset_with_margin'],now_ms=now_ms())
        exclusive_json(ROOT/'complete-pipeline-and-mode-fit.json',complete)
        f4r_fit.require_fit(complete)
    dated_caps=None
    if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
        dated_caps=daily.read_status(SHARED/'ledger.sqlite',binding=runtime.dual.binding(
            config['activation_binding'],config['scope_sha256']),policy_digest=runtime.dual.policy(
            config['scope_sha256']),now_ms=now_ms())['caps']
    limits=work_limits(report['priced_subset_with_margin'],shared_caps=dated_caps,
        split_utc=split_utc,transactions=costs.get('transactions'))
    config['per_cycle_work_limits']=limits
    if split_utc:
        config['finite_cycle_work_limits']={mode:work_limits(report['priced_subset_with_margin'],
            shared_caps=dated_caps,split_utc=True,transactions=costs['transactions'],mode=mode)
            for mode in ('canary','scheduled')}
    if finish_cost is not None:
        config['ongoing_work_limits']={mode:daily.costs(**{k:record['transaction'][k]
            for k in ('cpu_millis','read_bytes','output_bytes','wall_millis')})
            for mode,record in finish_cost['modes'].items()}
        config['finish_inclusive_price']=complete['inclusive_new_price']
        config['finish_prep_debit']=finish_cost['prep_debit']
        if CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
            config['finish_now_mode_prices']={mode:{k:record['transaction'][k]
                for k in daily.CAPS} for mode,record in finish_cost['modes'].items()}
        config['finite_hold_includes_installed_observation_and_closeout']=True
    else:
        config['ongoing_work_limits']={mode:dict(limits,wall_millis=min(limits['wall_millis'],
            n2_services.transaction_wall_seconds(mode)*1000)) for mode in n2_services.MODES}
    runtime.prepare_shared(config)
    if not CONTEXT:(SHARED/'foreman').mkdir(mode=0o750)
    exclusive_bytes(STAGE/'source.zip',read(NATIVE/'source.zip'))
    exclusive_json(ROOT/'qualified-costs.json',costs)
    exclusive_json(ROOT/'production-config.json',config)
    # Full PREP reservation is conservatively debited, not relabelled measured
    # CPU. It covers coding/controllers/native/failed preparation too.
    with runtime.original_db() as db:
        if CONTEXT:
            prep=f4r_context.authority_module(CONTEXT['name'])
            prep_token=prep.TOKEN
            prep_budget=finish_cost['prep_debit'] if finish_cost is not None else prep.PREP
            if CONTEXT['name'] in (f4r_context.RECEIPT_NAME,*f4r_context.PIN_CONTEXTS):
                # The combined price retains the FULL old3500 debit. It was
                # already closed FAILED at activation, never settle it twice
                # or relabel its failure as PASS. Charge only the new1600.
                prep.closed_prep(db)
                require(prep_budget==prep.PRICING_PREP,'F4RECEIPT_COMBINED_PREP_PRICE')
                prep_budget=prep.PREP
            if CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
                require(prep_budget==prep.PRICING_PREP,'F4GAP_PREP_PLUS_ALREADY_DEBITED_PROBE_PRICE')
                prep.pending(db,now_ms=now_ms())
                prep_budget=prep.PREP  # Probe already settled once; never debit twice.
                if CONTEXT['name']==f4r_context.FIT_NAME or CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
                    if CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS:
                        from tools.okx_overnight.f4commission_control import actual_prep
                    else:
                        from tools.okx_overnight.f4fit_control import actual_prep
                    prep_budget=actual_prep(db)
                    require((prep_budget['requests']==80 if CONTEXT['name'] in f4r_context.UTC_CONTEXTS else prep_budget['requests']==60)
                        and 0<prep_budget['response_bytes']<=prep.PRICING_PREP['response_bytes'],
                        'F4FIT_ACTUAL_RENEWAL_GETS_NO_SECOND_SETTLEMENT')
        else:
            recovery.pending(db,now_ms=now_ms())
            prep_token,prep_budget=recovery.TOKEN,recovery.PREP
        holds=(prep.prep_holds(db) if CONTEXT and CONTEXT['name'] in (f4r_context.PRODUCER_NAME,*f4r_context.REWINDOW_CONTEXTS) else
            prep.prep_holds() if CONTEXT and CONTEXT['name']==f4r_context.COMPLETE_M3_NAME
            else ((prep_token,prep_budget),))
        require({k:sum(b[k] for _,b in holds) for k in prep_budget}==prep_budget,
            'F4_PREP_FULL_HOLDS_SUM_NO_REFUND')
        for token,budget in holds:
            finite.settle(db,binding=authority['binding'],token=token,
                actual=budget,outcome='PASS',now_ms=now_ms(),temp_peak_bytes=512*MIB)
        exclusive_json(ROOT/'preparation-settlement-pair700.json',dict(status='PASS',
            basis='FULL_APPROVED_PREP_CONSERVATIVE_DEBIT_NOT_FAKE_MEASUREMENT',
            actual=prep_budget,original_token=prep_token,
            all_original_holds=[dict(token=t,budget=b) for t,b in holds]))
        budget=finite.costs(**{k:report['priced_subset_with_margin'][k] for k in finite.costs()})
        if finish_cost is not None:
            # Financial prepayment, not an installed-cycle completion claim.
            # Keep ONE original market generation. Both installed observations
            # and closeout retain a full conservative debit in this SAME hold;
            # the unchanged ongoing ledger independently meters actual work.
            budget={k:budget[k]+finish_cost['finalization'][k]+sum(
                v['transaction'][k] for v in finish_cost['modes'].values()) for k in budget}
        finite.reserve(db,binding=authority['binding'],token=runtime.WORKER_TOKEN,
            stage='F4',kind='WORKER',source_sha=cfg['source_zip_sha256'],budget=budget,
            now_ms=now_ms(),temp_peak_bytes=report['priced_subset_with_margin']['temp_peak_bytes'])
        exclusive_json(ROOT/'market-admission.json',dict(status='ONE_ORIGINAL_F4_WORKER_RESERVED',
            token=runtime.WORKER_TOKEN,source_zip_sha256=cfg['source_zip_sha256'],
            budget=budget,whole_fit_sha256=sha(read(ROOT/'whole-fit-before-admission-pair700.json'))))
    print(json.dumps(dict(status='READY_FOR_ONE_REAL_CANARY',source_zip_sha256=cfg['source_zip_sha256'])))




if __name__=="__main__":prepare()
