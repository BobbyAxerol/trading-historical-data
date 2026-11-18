"""Offline generated RFQ forward-envelope qualification, ORIGINAL native path.

No provider/canonical mount or release. These two independently timed shapes
measure capture/fsync/normalization, writer, physical audit/stage and union,
not exhaustive SDK traversal. They bound the enabled 16-MiB/16384-row cumulative
window guard, never an imaginary 64 * 128-MiB unexpanded allowance.
"""
import json
import resource
import signal
import time
import unittest

MIB = 1024**2
REPORTS = []
ONGOING_REPORTS = []


def projected(values):
    from tools.okx_overnight import f_finish_f4_rfq as rfq
    size = rows = 0
    for at in range(0, len(values), 100):
        value = rfq._expansion_projection(values[at:at+100], byte_limit=rfq.MAX_EXPANDED_BYTES,
            row_limit=rfq.MAX_EXPANDED_ROWS, used_bytes=size, used_rows=rows)
        size += value['expanded_source_bytes']; rows += value['expanded_source_rows']
    return size, rows


def near_envelope(shape):
    """Choose a deterministic accepted source close to the ACTUAL forward cap."""
    from collectors.okx.catalog import QualificationError
    from tests.test_okx_finish_f4_rfq import package, START, DAY
    assert shape in ('many-small', 'mixed-dense-metadata')

    def values_for(count, padding=0):
        values = []
        for offset, number in enumerate(reversed(range(10000, 10000+count))):
            value = package(number, START+DAY+number)
            if shape == 'many-small':
                # Native one-leg executions maximize small-package/row
                # cardinality under the SAME conservative byte envelope.
                value['legs'] = [value['legs'][0]]
            else:
                width = (16, 32, 64, 128)[offset % 4]
                value['legs'] = [dict(value['legs'][i % 2], tradeId='native-'+str(i)) for i in range(width)]
                value.update(strategy={'kind':'generated-mixed-leg', 'metadata':'m'*256}, inverse=False)
            if offset == 0 and padding:
                value['qualification_metadata'] = 'x'*padding
            values.append(value)
        return values+[package(30, START+DAY), package(29, START-1, eth=False)]

    def fits(count, padding=0):
        try: return projected(values_for(count, padding))
        except QualificationError: return None

    # Full pages stay native <=100 packages. The cumulative projection includes
    # excluded boundary packages and the possible cursor anomaly on EVERY page.
    lower, upper = 1, 5460
    assert fits(lower) is not None
    while lower < upper:
        middle = (lower+upper+1)//2
        if fits(middle) is None: upper = middle-1
        else: lower = middle
    count = lower
    lower, upper = 0, 2*MIB
    while lower < upper:
        middle = (lower+upper+1)//2
        if fits(count, middle) is None: upper = middle-1
        else: lower = middle
    values = values_for(count, lower); size, rows = projected(values)
    assert 0.995*16*MIB <= size <= 16*MIB and rows <= 16384
    return values, dict(shape=shape, packages=count, projected_source_bytes=size,
        projected_source_rows=rows, generated_wire_pages=(len(values)+99)//100,
        guard_is_cumulative_per_window=True, source_byte_cap=16*MIB, source_row_cap=16384)


class NativeForwardEnvelopeTests(unittest.TestCase):
    def measure(self, shape):
        from collectors.okx.numeric_archive import sha
        from tests.test_okx_finish_f4_cycle_liquidity_native import cycle, PREFIX
        from tests.test_okx_finish_f4_rfq import body, START, DAY, CYCLE
        from tests.test_okx_finish_f4_rfq_density_native import bytes_on_disk
        from tools.okx_overnight.a1_meter import process_io
        from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        from tools.okx_overnight.f_finish_f4_rfq import Bridge
        started = time.monotonic(); cpu = time.process_time(); read = process_io()['rchar']
        previous_signal = signal.getsignal(signal.SIGPROF)
        def cpu_stop(*_): raise TimeoutError('F4_RFQ_NATIVE_SHAPE_90_CPU_SECONDS_RETAINED')
        signal.signal(signal.SIGPROF, cpu_stop); signal.setitimer(signal.ITIMER_PROF, 90)
        try:
            values, envelope = near_envelope(shape); split = {}
            last_cpu, last_read, last_wall = cpu, read, started
            def checkpoint(name, model, case):
                nonlocal last_cpu, last_read, last_wall
                current_cpu, current_read, current_wall = time.process_time(), process_io()['rchar'], time.monotonic()
                split[name] = dict(cpu_seconds=current_cpu-last_cpu, rchar_bytes=current_read-last_read,
                    wall_seconds=current_wall-last_wall, temporary_bytes=bytes_on_disk(model.root, case.shadow))
                self.assertLess(current_cpu-cpu, 90)
                self.assertLessEqual(split[name]['temporary_bytes'], 128*MIB)
                last_cpu, last_read, last_wall = current_cpu, current_read, current_wall
            with cycle(get_budget=64) as (model, case, public, composed):
                baseline = sha(case.shadow/case.prefix/'locator.sqlite')
                window = NativePage('rfq_packages', 'ETH', START, START+2*DAY)
                checkpoint('fixture_shape_selection_and_original_old_baseline', model, case)
                with Bridge(model.store, window, base=composed.base, cycle=CYCLE,
                        wire_factory=model.wire_factory, guard=model.guard, charge=model.charge, max_pages=64) as bridge:
                    model.bridge = bridge
                    for at in range(0, len(values), 100):
                        page = bridge.next_page(); self.assertIsNotNone(page)
                        model.body = body(*values[at:at+100]); model.now += 1010
                        bridge.capture(page)
                    self.assertIsNone(bridge.next_page())
                    state = bridge._state()
                    self.assertEqual(sum(p['expanded_source_bytes'] for p in state['pages']), envelope['projected_source_bytes'])
                    self.assertEqual(sum(p['expanded_source_rows'] for p in state['pages']), envelope['projected_source_rows'])
                    self.assertEqual(len(state['pages']), envelope['generated_wire_pages'])
                    checkpoint('production_capture_raw_fsync_normalization', model, case)
                    writer = _original_writer()
                    for _ in range(256):
                        if not writer(model.store, model.guard, force=True): break
                    else: self.fail('original native writer did not drain')
                    rows, payload_bytes = model.store.db.execute('SELECT count(*),sum(length(payload)) FROM records').fetchone()
                    self.assertLessEqual(payload_bytes, envelope['projected_source_bytes'])
                    checkpoint('production_native_source_writer', model, case)
                    # Production calls stage() once; it performs the original
                    # full physical source audit itself. Do not inject a second
                    # audit into the priced production phase just for timing.
                    stage = composed.stage(bridge)
                    source_audit = stage['source_audit']
                    self.assertTrue(source_audit['source_qualified_for_this_window'])
                    self.assertTrue(source_audit['native_part_audit_performed'])
                    self.assertEqual(source_audit['rows'], rows)
                    checkpoint('production_stage_with_original_physical_source_audit', model, case)
                    phase_bound = bridge.phase_fence.check(force=True)
                result = composed.finish(prefix=PREFIX, snapshot_id='guard-envelope-'+shape)
                self.assertEqual(result['new_rows'], stage['new_rows'])
                self.assertEqual(sha(case.shadow/case.prefix/'locator.sqlite'), baseline)
                self.assertEqual(len(model.calls), envelope['generated_wire_pages'])
                self.assertFalse(result['consumer_released'])
                checkpoint('production_one_original_union', model, case)
                report = dict(envelope, source_rows=rows, source_payload_bytes=payload_bytes,
                    new_rows=stage['new_rows'], measured_steps=split,
                    production_cpu_seconds=sum(value['cpu_seconds'] for key, value in split.items()
                        if key.startswith('production_')),
                    production_rchar_bytes=sum(value['rchar_bytes'] for key, value in split.items()
                        if key.startswith('production_')),
                    cpu_seconds=time.process_time()-cpu, rchar_bytes=process_io()['rchar']-read,
                    wall_seconds=time.monotonic()-started,
                    temporary_peak_bytes=max(value['temporary_bytes'] for value in split.values()),
                    peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    raw_and_checkpoint_preserved=True, original_old_index_is_full_density=False,
                    exhaustive_sdk_traversal_is_not_production_cost=True, provider_requests=0,
                    consumer_released=False, updater_commissioned=False,
                    arbitrary_unmeasured_shapes_are_not_qualified=True)
                report['enforced_source_phase'] = dict(phase_bound,
                    cpu_limit_seconds=bridge.phase_fence.cpu_limit,read_limit_bytes=bridge.phase_fence.read_limit,
                    includes_capture_writer_audit_stage=True, common_union_included=False,
                    actual_process_and_cgroup=True)
                self.assertLess(report['cpu_seconds'], 90)
                REPORTS.append(report)
                print('F4_RFQ_FORWARD_ENVELOPE '+json.dumps(report, sort_keys=True), flush=True)
        finally:
            signal.setitimer(signal.ITIMER_PROF, 0); signal.signal(signal.SIGPROF, previous_signal)

    def test_many_small_packages_near_actual_16mib_guard_full_original_native_pipeline(self):
        self.measure('many-small')

    def test_mixed_dense_legs_and_metadata_near_16mib_guard_full_original_native_pipeline(self):
        self.measure('mixed-dense-metadata')

    def test_over_cap_irrelevant_legs_retains_physical_raw_and_exact_cursor_before_expansion(self):
        from unittest.mock import patch
        from collectors.okx.catalog import QualificationError
        from tests.test_okx_finish_f4_rfq import generated, package, body, START, DAY
        from tools.okx_overnight import f_finish_f4_rfq as rfq
        with generated() as model:
            item = package(40, START-1, eth=False)
            item['legs'] = [dict(item['legs'][i % 2], tradeId='irrelevant-'+str(i)) for i in range(128)]
            item['metadata'] = 'x'*100000
            model.body = body(item); state = model.bridge._state(); page = model.bridge.next_page()
            with patch.object(rfq, 'rfq_page_rows', side_effect=AssertionError('expansion ran')) as expansion:
                with self.assertRaisesRegex(QualificationError, 'FORWARD_EXPANSION_BUDGET_STOP_RETAINED'):
                    model.bridge.capture(page)
                expansion.assert_not_called()
            self.assertEqual(model.bridge._state(), state); self.assertEqual(model.bridge.next_page(), page)
            self.assertEqual(model.store.db.execute('SELECT count(*) FROM records').fetchone()[0], 0)
            raw = model.store.db.execute('SELECT path,sha,bytes FROM raw').fetchone()
            # Raw schema is authenticated by the real Store/retained receipt;
            # no cursor or financial row can move after the forward refusal.
            self.assertIsNotNone(raw)
            path = model.store.root/raw[0]
            self.assertTrue(path.is_file())
            self.assertEqual(path.read_bytes(), model.body)
            self.assertEqual(raw[2], len(model.body))
            self.assertEqual(len(model.calls), 1)

    def test_exact_16384_projected_row_cap_also_precedes_irrelevant_expansion(self):
        import hashlib
        from unittest.mock import patch
        from collectors.okx.catalog import QualificationError
        from tests.test_okx_finish_f4_rfq import package, body, START, DAY
        from tools.okx_overnight import f_finish_f4_rfq as rfq
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        # Native pages cap100*129 rows, so the exact16384 cap is cumulative;
        # invoke the REAL normalizer with a near-cap prior projection counter.
        raw = body(package(40, START-1, eth=False)); observed = START+3*DAY
        receipt = dict(http_status=200, bytes=len(raw), response_sha256=hashlib.sha256(raw).hexdigest(),
            observed_at_ms=observed)
        page = NativePage('rfq_packages', 'ETH', START, START+2*DAY)
        with patch.object(rfq, 'rfq_page_rows', side_effect=AssertionError('expansion ran')) as expansion:
            with self.assertRaisesRegex(QualificationError, 'FORWARD_EXPANSION_BUDGET_STOP_RETAINED'):
                rfq.normalize(page, raw, receipt, ingested_ms=observed,
                    expanded_used_rows=rfq.MAX_EXPANDED_ROWS-3)
            expansion.assert_not_called()

    def test_real_ongoing_ledger_original_rfq_and_both_nitro_native_paths_one_union(self):
        """Generated certificate content is NOT an actual host commission.

        This case exercises the REAL qualified-mode implementation, original
        GET settlements, provenance/financial projectors, Parquet auditors and
        union. Actual protected certificate/kernel/host/consumer activation is
        still a separate production gate, never this fixture's callback.
        """
        from decimal import Decimal
        from collectors.okx.numeric_archive import sha
        from tests.test_okx_finish_f4_cycle_liquidity_native import cycle, PREFIX
        from tests.test_okx_finish_f4_ongoing import fixture, pin, admission
        from tests.test_okx_finish_f4_rfq import body as packages, package, START, DAY, CYCLE
        from tests.test_okx_finish_f4_nitro import body as candles, SPREAD
        from tests.test_okx_finish_f4_rfq_density_native import bytes_on_disk
        from tools.okx_overnight import f_finish_f4_ongoing as ongoing
        from tools.okx_overnight.f_finish_f4_liquidity_delta import _original_writer
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        from tools.okx_overnight.f_finish_f4_nitro import Bridge as NitroBridge
        from tools.okx_overnight.f_finish_f4_rfq import Bridge as RfqBridge
        from tools.okx_overnight.f_finish_f4_venue import VenueWire
        # Keep the original ongoing DB open through PublicHistory.close(),
        # whose last real guard still authenticates the SAME pending Work.
        with fixture() as (_, shared, registry, frozen, auth), cycle() as (model, case, public, composed):
            body = frozen.document()
            daily = NativePage('candles_1Dutc', SPREAD, START, START+2*DAY).series()
            member = [daily.family, daily.dataset, daily.kind, daily.identity]
            if member not in body['series']: body['series'].append(member)
            frozen = pin(body)
            admitted = admission(shared, registry, frozen, auth, model.now)
            work = admitted.reserve_work(cycle=CYCLE, limits=dict(cpu_millis=100000,
                wall_millis=600000, read_bytes=512*MIB, output_bytes=128*MIB), now_ms=model.now)
            ledger = ongoing.CycleLedger(admitted, work, clock_ms=lambda:model.now)
            initial_links = shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0]
            initial_gets = shared.db.execute("SELECT count(*) FROM reservations WHERE kind='get'").fetchone()[0]
            baseline = sha(case.shadow/case.prefix/'locator.sqlite')
            wire_root = model.root/'qualified-ongoing-wire'; wire_root.mkdir()
            calls = []; wires = []
            def transport(*args): calls.append(args); return model.body, dict(http_status=200)
            def guard(): ledger.guard(model.now)
            def factory(page):
                wire = VenueWire(venue_windows=(), native_pages=(page,),
                    native_authenticate=model.bridge.authenticate_page, pauses=registry, ledger=ledger,
                    root=wire_root, cycle=CYCLE, spreads=(SPREAD,), clock_ms=lambda:model.now,
                    guard=lambda reserved:guard(), growth=lambda:bytes_on_disk(model.root, case.shadow),
                    transport=transport)
                wires.append(wire); return wire
            model.guard = composed.guard = public.guard = guard
            for kind in ('rfq_packages', 'candles_1m', 'candles_1Dutc'):
                if kind == 'rfq_packages':
                    window = NativePage(kind, 'ETH', START, START+2*DAY); cls = RfqBridge
                    model.body = packages(package(31, START+DAY+1), package(30, START+DAY),
                        package(29, START-1, eth=False))
                else:
                    step = 60000 if kind == 'candles_1m' else DAY
                    window = NativePage(kind, SPREAD, START, START+(8 if step == 60000 else 2)*step)
                    cls = NitroBridge
                    model.body = candles(*reversed(range(START-step, window.end_ms, step)))
                model.now += 1010
                with cls(model.store, window, base=composed.base, cycle=CYCLE, wire_factory=factory,
                        guard=guard, charge=model.charge) as bridge:
                    model.bridge = bridge; bridge.capture(window)
                    writer = _original_writer()
                    for _ in range(16):
                        if not writer(model.store, guard, force=True): break
                    else: self.fail('original ongoing native writer did not drain')
                    audit = bridge.audit_source(native=True)
                    self.assertTrue(audit['source_qualified_for_this_window'])
                    composed.stage(bridge)
            phase=bridge.phase_fence
            nitro_phase=dict(phase.check(force=True),cpu_limit_seconds=phase.cpu_limit,
                read_limit_bytes=phase.read_limit,actual_process_and_cgroup=True,
                cadences=['1m','1Dutc'],cumulative_same_original_store=True,
                includes_capture_writer_audit_stage=True,common_union_included=False)
            self.assertEqual((phase.cpu_limit,phase.read_limit),(30,64*MIB))
            result = composed.finish(prefix=PREFIX, snapshot_id='generated-qualified-ongoing')
            self.assertEqual(result['new_rows'], 11); self.assertFalse(result['consumer_released'])
            self.assertEqual(sha(case.shadow/case.prefix/'locator.sqlite'), baseline)
            self.assertEqual(len(calls), 3)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM f4_finite_links').fetchone()[0], initial_links)
            self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE kind='get'").fetchone()[0], initial_gets+3)
            self.assertFalse(hasattr(ledger, 'fdb')); self.assertFalse(hasattr(ledger, '_link'))
            rows = [json.loads(value[0]) for value in model.store.db.execute('SELECT payload FROM records ORDER BY id')]
            leg = next(row for row in rows if row['dataset'] == 'rfq_leg' and row['instrument'] == 'ETH-USDT-SWAP')
            candle = next(row for row in rows if row['dataset'] == 'nitro_candle')
            self.assertEqual(Decimal(leg['price']), Decimal('3000.000000000000000001'))
            self.assertEqual(Decimal(candle['open']), Decimal('-1.000000000000000001'))
            self.assertEqual({row['bar'] for row in rows if row['dataset'] == 'nitro_candle'}, {'1m', '1Dutc'})
            for wire in wires:
                self.assertIs(wire.ledger, ledger); self.assertIs(wire.pauses, registry)
            report = dict(original_gets=3,
                new_finite_links=0, original_native_auditors=True, one_original_union=True,
                generated_graph_is_not_actual_host_commissioning=True, provider_requests=0,
                consumer_released=False, updater_commissioned=False,nitro_source_phase=nitro_phase)
            ONGOING_REPORTS.append(report)
            print('F4_ONGOING_NATIVE_GENERATED '+json.dumps(report, sort_keys=True), flush=True)


if __name__ == '__main__': unittest.main()
