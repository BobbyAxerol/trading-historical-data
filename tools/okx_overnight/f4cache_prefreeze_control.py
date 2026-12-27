"""Approved metadata-only successor. No retry, hold insertion or import IO."""
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4cache_prefreeze as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight import f4rewindow_control as common
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

MODULE = 'tools/okx_overnight/f4cache_prefreeze_control.py'


def retained():
    root = c.CONTROL/a.parent.ROOT_NAME
    facts = {}
    for name, pin in a.FAILURES.items():
        f.require(common.sha(common.read(root/name)) == pin, 'F4PREFREEZE_KEEP_FAILED_BYTES')
        facts[name] = pin
    value = common.doc(root/'action-freeze_a-result.json')
    f.require(value['status'] == 'STOP_RETAINED' and
              value['charged_upper'] == a.parent.plan()['actions']['freeze_a'] and
              common.doc(root/'STOP.json')['action'] == 'freeze_a', 'F4PREFREEZE_KEEP_FULL_FAILED_PRICE')
    f.require(sorted(p.name for p in root.glob('action-*-intent.json')) == ['action-freeze_a-intent.json']
              and not list(root.glob('native-*')) and not list(root.glob('full-density-*'))
              and not (root/'renewal').exists(), 'F4PREFREEZE_ONLY_FAILED_FREEZE_NO_STARTED_WORK')
    for rel, root_name, count in (('native-102-2g', a.OLD_ROOT_NAME, 1326),
            ('native-110-2g', a.PREDECESSOR_ROOT, 1374), ('native-120-2g', a.UTC_ROOT_NAME, 1531)):
        path = c.CONTROL/root_name/rel/'config.json'
        f.require(path.resolve() == path and path.is_file(), 'F4PREFREEZE_PHYSICAL_ANCESTRY_PATH')
        raw = common.read(path); cfg = json.loads(raw)
        f.require(cfg['params']['expected_tests'] == count and
                  len(cfg['params']['expected_test_ids']) == count, 'F4PREFREEZE_RETAIN_ANCESTRY_COUNTS')
        facts[rel] = common.sha(raw)
    return facts


def begin():
    from tools.okx_overnight import f4commission_control as ctl, f4full_measure, f4r_stop, n04_budget as daily
    from tools.okx_overnight import f4cache_control, f4replacement_control
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4prep_closeout_action import own_cpu
    enforce(memory_bytes=f.GIB); resource.setrlimit(resource.RLIMIT_CPU, (19, 20)); signal.alarm(60)
    cpu, started = own_cpu(), time.monotonic()
    f.require(a.selected() and os.getuid() == os.geteuid() == 1000 and
              os.environ.get('PRIMUS_HMD_F4_PREFREEZE_APPROVED') == 'approved', 'F4PREFREEZE_EXACT_OWNER')
    a.clock(time.time(), initial=True)
    root, repo = c.context()['root'], ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists(), 'F4PREFREEZE_ONE_UNUSED_ROOT_STAGE')
    card, source = common.read(repo/a.DOC), common.read(repo/MODULE)
    commit = common.call(['git', 'rev-parse', 'HEAD']).decode().strip()
    f.require(common.sha(card) == a.PROPOSAL and common.call(['git', 'show', a.CARD_COMMIT+':'+a.DOC]) == card
              and common.call(['git', 'show', commit+':'+MODULE]) == source, 'F4PREFREEZE_COMMITTED_CARD_SOURCE')
    facts = retained(); older = f4cache_control.retained()
    counts = f4replacement_control.actual_start_counts()
    from tools.okx_overnight.f4_utc_cache_requalification_plan import projected_starts
    projected = projected_starts(counts['counts'])
    names = f4full_measure.preflight_names()
    host, health = ctl.activation.host(), a.health()
    old = c.CONTROL/a.parent.ROOT_NAME
    shared = daily.read_status(ctl.SHARED/'ledger.sqlite', binding=f4r_stop.SHARED_BINDING,
                              policy_digest=f4r_stop.SHARED_POLICY, now_ms=ctl.now())
    f.require(shared['pending_reservations'] == 0 and shared['stop_reason'] is None and
              shared['historical_stop_acknowledged'], 'F4PREFREEZE_SHARED_QUIESCENT_ACK')
    f.require(common.sha(common.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
              == a.MANIFEST, 'F4PREFREEZE_NO_MANIFEST_REPIN')
    # All old headroom/calendar forecasts remain retained, NOT re-labelled as
    # new qualification. Matching and fresh COMPLETE fit remain mandatory.
    with ctl.original_db() as db:
        a.predecessor(db); a.parent.hold_rows(db)
        before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md', card)
        for name in ('clock.json', 'previous-read-manifest.json', 'read-manifest.json', 'source-audit.json',
                     'metadata-handoff-1.json', 'retained-metadata-handoff.json', 'pre-qualification-calendar.json'):
            exclusive_bytes(root/name, common.read(old/name))
        exclusive_json(root/'action-plan.json', a.plan())
        exclusive_json(root/'planning-posted.json', common.doc(old/'planning-posted.json'))
        exclusive_json(root/'retained-source-correction.json', dict(root=str(old), facts=facts,
            older_utc_failure=older, retained_full_failed_upper=a.parent.plan()['actions']['freeze_a'],
            all_holds_unchanged=True, original_UTC_renewal_not_reallocated=True))
        exclusive_json(root/'host-names-preflight.json', names)
        exclusive_json(root/'actual-start-counts.json', dict(counts, projected=projected))
        common.bootstrap_contract(root)
        exclusive_json(root/'activation-intent.json', dict(upper=a.METADATA, commit=commit,
            host=host, health=health, shared=shared, provider_requests=0, new_holds=0))
        receipt = a.install(db, source_commit=commit, source_sha256=common.sha(source),
                            retained_sha256=common.sha(f.encoded(facts)), now_ms=ctl.now())
        exclusive_json(root/'authority.json', receipt)
        a.pending(db, now_ms=ctl.now())
        f.require(before == db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
                  'F4PREFREEZE_NO_HOLD_INSERT_UPDATE_OR_SETTLEMENT')
        f.require(own_cpu()-cpu < a.METADATA['cpu_millis']*1000 and time.monotonic()-started < 60,
                  'F4PREFREEZE_METADATA_POSTED_BOUND')
        exclusive_json(root/'activation-result.json', dict(status='APPEND_ONLY_SOURCE_WITNESS_PASS',
            upper=a.METADATA, old_failed_root=str(old), holds=7, new_holds=0, provider_requests=0,
            old_costs_reset=False, new_source_commit=commit))
    signal.alarm(0)
    print(json.dumps(dict(status='APPEND_ONLY_SOURCE_WITNESS_PASS', root=str(root))))


if __name__ == '__main__':
    import sys
    if sys.argv[1:] == ['begin']: begin()
    elif sys.argv[1:] == ['commissioning']:
        from tools.okx_overnight.f4cache_control import commissioning
        commissioning()
    else: raise ValueError('F4PREFREEZE_EXACT_ACTION')
