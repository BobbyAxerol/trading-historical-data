"""Approved append-only offline correction; no starts or writes at import."""
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4cache_authority as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

MODULE = 'tools/okx_overnight/f4cache_control.py'
RETAINED = {
    'authority.json': '04f272c9f87ea7b7fe2d9bc331c0d97cf59403d82aab8d70d61a120aa9a7925e',
    'STOP.json': '87f26489fda42240470e70d35f2a2ae6fb649b809fc75569992574c1a1de6985',
    'action-finite-result.json': 'c8d6cc18539b034a814bc2411ca4dee9f8afb64bf51072fa2543fbdf5f9cb4f6',
    'full-density-clock-corrected/finite/result.json': '78792d9b41e4a370c03bf76d7099143ac63759e0939c4f6b2971cf9504cec455',
    'full-density-clock-corrected/finite/terminal.json': '2339f2b3996b74c6bb563261cbd109d8c20fd52c681975a7439000150150919d',
    'full-density-clock-corrected/finite/inspect.json': '3fc5078d89d95b7e664177e574cee2d9cf295525a3956262c8bf0c3a1fa78dc9',
}


def retained():
    root = c.CONTROL/a.RETAINED_ROOT_NAME
    facts = {}
    for name, pin in RETAINED.items():
        f.require(common.sha(common.read(root/name)) == pin, 'F4CACHE_KEEP_EXACT_FAILURE_EVIDENCE')
        facts[name] = pin
    f.require(common.doc(root/'STOP.json')['status'] == 'STOP_RETAINED', 'F4CACHE_FAILURE_NOT_RELABELLED')
    for name in ('action-ongoing-intent.json', 'action-create-intent.json', 'action-renewal-intent.json',
                 'renewal/completion.json'):
        f.require(not (root/name).exists(), 'F4CACHE_NO_PREDECESSOR_DOWNSTREAM_OR_GET')
    for rel, exit_code in (('native-120-2g', 0), ('native-121-1g', 0),
                          ('full-density-clock-corrected/finite', 1)):
        saved = common.doc(root/rel/'inspect.json')
        actual = json.loads(common.call(['sudo', '-n', 'docker', 'inspect', saved['Id']]))[0]
        state = actual['State']
        f.require(actual['Id'] == saved['Id'] and state['Status'] == 'exited' and
                  state['Pid'] == 0 and state['ExitCode'] == exit_code and
                  state['OOMKilled'] is False and actual['RestartCount'] == 0,
                  'F4CACHE_ACTUAL_RETAINED_TERMINALS')
        facts[rel+'/inspect.json'] = common.sha(common.read(root/rel/'inspect.json'))
    for rel in ('native-120-2g', 'native-121-1g'):
        f.require(common.sha(common.read(root/rel/'source.zip')) ==
                  '5bac18da428243b82658b495c647c9c7bbbe5931d4859ee8fbd0f9035dfba9f6',
                  'F4CACHE_OLD_IDENTICAL_ZIP_UNCHANGED')
    return facts


def headrooms(db, prices):
    from tools.okx_overnight import f4commission_control as ctl, f4_transaction_costs
    a.hold_rows(db, include_new=False)
    f.require(f._meta(db, a.BINDING, ctl.now(), active=False)[5] is None,
              'F4CACHE_ORIGINAL_LEDGER_NOT_STOPPED')
    tx = f4_transaction_costs.build(terms=prices['finite_cost']['terms'],
                                   pins=prices['finite_cost']['pins'], watermark=True)
    pending = {k: a.EXTRA[k]+tx['full_price'][k]+prices['finalization'][k]+
               sum(v['transaction'][k] for v in prices['modes'].values()) for k in a.EXTRA}
    charged = f._totals(db)
    whole = ctl.whole(dict(charged=charged))
    for before, caps in ((charged, a.FINITE_CAPS), (whole, a.WHOLE_CAPS),
            (f._totals(db, 'F4'), dict(zip(('cpu_millis', 'read_bytes', 'output_bytes'), a.STAGE_CAP)))):
        f.require(all(before[k]+pending[k] <= v for k, v in caps.items()),
                  'F4CACHE_KEEP_OLD_CHARGES_AND_ALL_REMAINING_HEADROOMS')
    return dict(charged=charged, whole=whole, new_remaining=pending, old_costs_reset=False)


def begin():
    from tools.okx_overnight import f4commission_control as ctl, f4full_measure, f4r_stop, n04_budget as daily
    from tools.okx_overnight import f4replacement_control, f4utc_control
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB)
    resource.setrlimit(resource.RLIMIT_CPU, (95, 100)); signal.alarm(180)
    f.require(a.selected() and os.getuid() == os.geteuid() == 1000 and
              os.environ.get('PRIMUS_HMD_F4_CACHE_APPROVED') == 'approved', 'F4CACHE_EXACT_OWNER')
    a.clock(time.time(), initial=True)
    root, repo = c.context()['root'], ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(), 'F4CACHE_ONE_ROOT_UNUSED_STAGE9')
    card, source = common.read(repo/a.DOC), common.read(repo/MODULE)
    commit = common.call(['git', 'rev-parse', 'HEAD']).decode().strip()
    f.require(common.sha(card) == a.PROPOSAL and
              common.call(['git', 'show', a.CARD_COMMIT+':'+a.DOC]) == card and
              common.call(['git', 'show', commit+':'+MODULE]) == source, 'F4CACHE_COMMITTED_CARD_SOURCE')
    facts = retained()
    counts = f4replacement_control.actual_start_counts()
    from tools.okx_overnight.f4_utc_cache_requalification_plan import projected_starts
    projected = projected_starts(counts['counts'])
    names, host, health = f4full_measure.preflight_names(), ctl.activation.host(), a.health()
    old = c.CONTROL/a.RETAINED_ROOT_NAME
    # The failed UTC matching produced no qualified prices. Retain the prior
    # authenticated forecast, clearly not qualification for the cache fix.
    prices = common.doc(c.CONTROL/a.parent.parent.ROOT_NAME/'pre-renewal-qualified-prices.json')
    shared = daily.read_status(ctl.SHARED/'ledger.sqlite', binding=f4r_stop.SHARED_BINDING,
                              policy_digest=f4r_stop.SHARED_POLICY, now_ms=ctl.now())
    from tools.okx_overnight import f4complete_preflight, f4_transaction_costs
    tx = f4_transaction_costs.build(terms=prices['finite_cost']['terms'],
                                   pins=prices['finite_cost']['pins'], watermark=True)
    f.require(shared['pending_reservations'] == 0 and shared['stop_reason'] is None and
              shared['historical_stop_acknowledged'], 'F4CACHE_SHARED_CLEAN_KEEP_ACK')
    packed = f4complete_preflight.calendar_fit(dict(prices, transactions=tx,
        finite_price=tx['full_price'], prep_debit=a.PRICING_PREP), now_ms=ctl.now(),
        charged=shared['charged'], prep_wall_millis=a.plan()['full_wall_upper_seconds']*1000, policy=a)
    f.require(common.sha(common.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
              == a.MANIFEST, 'F4CACHE_NO_MANIFEST_REPIN')
    with ctl.original_db() as db:
        accounting = headrooms(db, prices)
        a.predecessor(db)
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md', card)
        exclusive_json(root/'clock.json', dict(prep_end_epoch=a.PREP_END, deadline_epoch=a.DEADLINE,
            first_epoch=a.FIRST, preparation_first_epoch=a.PREPARATION_FIRST, clock_reset_allowed=False))
        for name in ('previous-read-manifest.json', 'read-manifest.json', 'source-audit.json', 'metadata-handoff-1.json'):
            exclusive_bytes(root/name, common.read(old/name))
        exclusive_json(root/'retained-metadata-handoff.json', dict(root=str(old), ordinal=1, max_total=5))
        exclusive_json(root/'actual-start-counts.json', dict(counts, projected=projected))
        exclusive_json(root/'complete-retained-accounting.json', dict(facts=facts, headrooms=accounting))
        exclusive_json(root/'action-plan.json', a.plan())
        exclusive_json(root/'planning-posted.json', dict(upper=a.plan()['actions']['planning'],
            basis='FULL_600CPU_8GIB_256MIB_INCLUDES_PRIOR_FIX_AND_PROPOSAL_NO_REFUND'))
        exclusive_json(root/'host-names-preflight.json', names)
        common.bootstrap_contract(root)
        exclusive_json(root/'pre-qualification-calendar.json', dict(packed,
            qualification='OLD_SOURCE_FORECAST_NOT_NEW_QUALIFICATION'))
        exclusive_json(root/'activation-intent.json', dict(host=host, health=health,
            shared=shared, actual_counts=counts['counts'], provider_requests=0, old_costs_reset=False))
        receipt = a.install(db, source_commit=commit, source_sha256=common.sha(source),
                            retained_sha256=common.sha(f.encoded(facts)), now_ms=ctl.now())
        exclusive_json(root/'authority.json', receipt)
        f.reserve(db, binding=a.BINDING, token=a.EXTRA_TOKEN, stage='F4', kind='PREP',
                  source_sha=common.sha(source), budget=a.EXTRA, now_ms=ctl.now(), temp_peak_bytes=4*f.GIB)
        a.pending(db, now_ms=ctl.now())
        exclusive_json(root/'activation-result.json', dict(status='SEVEN_EXACT_PREP_HOLDS_NO_MARKET',
            finite=f.status(db, binding=a.BINDING, now_ms=ctl.now()), new_holds=1,
            new_provider_allocation=0, provider_requests=0))
    signal.alarm(0)
    print(json.dumps(dict(status='SEVEN_EXACT_PREP_HOLDS_NO_MARKET', root=str(root))))


def commissioning():
    from tools.okx_overnight import f4single_control, f4now_waiter as waiter
    from tools.okx_overnight import f4_production18_runtime as runtime
    import subprocess
    policy = c.authority_module(os.environ.get(c.KEY))
    f.require(os.environ.get(c.KEY) in (c.CACHE_NAME, c.PREFREEZE_NAME) and policy.selected()
              and os.environ.get('PRIMUS_HMD_F4_CACHE_APPROVED') == 'approved',
              'F4CACHE_COMMISSIONING_EXACT_OWNER_CONTEXT')
    f4single_control.renew_admit_canary()
    cfg = runtime.approved_config()
    pin, source = cfg['source_zip_sha256'], runtime.STAGE/'source.zip'
    code = c.prefix()+f'import hashlib,sys;from pathlib import Path;p=Path({str(source)!r});b=p.read_bytes();'+\
        f'assert len(b)<=4194304 and hashlib.sha256(b).hexdigest()=={pin!r};sys.path.insert(0,str(p));'+\
        'from tools.okx_overnight.f4now_waiter import main;main()'
    args = ['sudo', '-n', 'systemd-run', '--unit='+waiter.UNIT.removesuffix('.service'),
        '--property=User=bobby', '--property=WorkingDirectory='+str(runtime.packet.REPO),
        '--property=Slice=primus-build.slice', '--property=CPUQuota=25%',
        '--property=MemoryMax='+str(512*1024**2), '--property=MemorySwapMax=0',
        '--property=TasksMax=128', '--property=Restart=no',
        '--property=RuntimeMaxSec='+str(max(1, int(policy.DEADLINE-time.time()))),
        '--setenv=PRIMUS_HMD_FINISH_F_APPROVED=approved', '--setenv='+c.KEY+'='+os.environ[c.KEY],
        '/usr/bin/python3', '-I', '-B', '-c', code]
    exclusive_json(c.context()['root']/'waiter-launch-intent.json', dict(argv=args,
        source_zip_sha256=pin, deadline_epoch=policy.DEADLINE, no_idle_build_slot=True))
    subprocess.run(args, check=True, timeout=20)
    exclusive_json(c.context()['root']/'waiter-launched.json', dict(unit=waiter.UNIT,
        status='CANARY_PASS_FROZEN_WAITER_STARTED_NOT_COMMISSIONED', source_zip_sha256=pin))


if __name__ == '__main__':
    import sys
    if sys.argv[1:] == ['begin']: begin()
    elif sys.argv[1:] == ['commissioning']: commissioning()
    else: raise ValueError('F4CACHE_EXACT_ACTION')
