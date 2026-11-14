"""Tiny stdlib synthetic fixtures, never actual container/canary qualification."""
import copy
from pathlib import Path
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.commissioning_readiness import (
    ExecutionProfile, GIB, MonitorGate, PINNED_IMAGE, execution_evidence,
    gap_windows, incremental_window, release_inputs,
)
from collectors.okx.core_history import HistoryRequest
from collectors.okx.liquidity_pilot.liquidity import RfqBoundary, rfq_boundary
from collectors.okx.liquidity_pilot.operations import assess
from collectors.okx.numeric_archive import ArchiveError


class ExecutionEvidenceTests(unittest.TestCase):
    def fixture(self, network='none'):
        command = ['-I', '-B', '-c', 'frozen bootstrap']
        mounts = {'/source.zip': ('/private/source.zip', False),
            '/canonical': ('/storage/_primus_metadata', False),
            '/output': ('/private/generation', True)}
        document = dict(Id='a'*64, Image=PINNED_IMAGE, RestartCount=0,
            Config=dict(User='1000:1000', Entrypoint=['python'], Cmd=command),
            HostConfig=dict(NanoCpus=1000000000, Memory=2*GIB, MemorySwap=2*GIB,
                PidsLimit=128, ReadonlyRootfs=True, Privileged=False, CapDrop=['ALL'],
                CapAdd=None, SecurityOpt=['no-new-privileges'], NetworkMode=network,
                CgroupParent='primus-build.slice', PidMode='', IpcMode='private',
                RestartPolicy=dict(Name='no')),
            Mounts=[dict(Type='bind', Destination=target, Source=value[0], RW=value[1])
                for target, value in mounts.items()])
        kernel = dict(uid=1000, euid=1000, container_hostname='a'*12,
            source_zip_sha256='b'*64, root_readonly=True, no_new_privileges='1',
            capabilities_effective='0000000000000000', capabilities_permitted='0000000000000000',
            capabilities_bounding='0000000000000000', namespaces=dict(net='net:[4]', pid='pid:[5]', ipc='ipc:[6]'),
            interfaces=['lo'] if network == 'none' else ['eth0', 'lo'],
            cgroup={'cpu.max':'100000 100000', 'memory.max':str(2*GIB),
                'memory.swap.max':'0', 'pids.max':'128', 'oom_kill':0})
        expected = dict(container_id='a'*64, command=command, source_zip_sha256='b'*64,
            host_namespaces=dict(net='net:[1]', pid='pid:[2]', ipc='ipc:[3]'),
            expected_mounts=mounts, profile=ExecutionProfile(1, 2*GIB, network))
        return document, kernel, expected

    def test_offline_and_live_evidence_never_commission_from_synthetic_documents(self):
        for network in ('none', 'bridge'):
            doc, kernel, expected = self.fixture(network)
            result = execution_evidence(doc, kernel, **expected)
            self.assertFalse(result['commissioned'])
            self.assertFalse(result['actual_collection_attested'])
            self.assertFalse(result['live_canary_qualified'])

    def test_native_python_or_socket_mock_is_not_a_container(self):
        _, kernel, expected = self.fixture()
        with self.assertRaisesRegex(QualificationError, 'NOT_NATIVE_OR_SOCKET_MOCK'):
            execution_evidence({'scope':'primus-build', 'socket_connect_mocked':True}, kernel, **expected)

    def test_every_actual_container_resource_and_security_field_is_required(self):
        changes = dict(NanoCpus=2000000000, Memory=GIB, MemorySwap=4*GIB, PidsLimit=256,
            ReadonlyRootfs=False, Privileged=True, CapDrop=[], CapAdd=['NET_ADMIN'],
            SecurityOpt=[], NetworkMode='host', CgroupParent='', PidMode='host', IpcMode='host',
            RestartPolicy={'Name':'always'})
        for key, value in changes.items():
            doc, kernel, expected = self.fixture();doc['HostConfig'][key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)

    def test_image_identity_user_command_and_restart_are_exact(self):
        for section, key, value in ((None, 'Image', 'python:latest'), (None, 'Id', 'c'*64),
                (None, 'RestartCount', 1), ('Config', 'User', '0:0'),
                ('Config', 'Cmd', ['different']), ('Config', 'Entrypoint', ['sh'])):
            doc, kernel, expected = self.fixture();(doc if section is None else doc[section])[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)

    def test_kernel_identity_security_and_resources_cannot_be_assumed_from_inspect(self):
        bad = dict(uid=0, euid=0, container_hostname='other', source_zip_sha256='c'*64,
            root_readonly=False, no_new_privileges='0', capabilities_effective='1',
            capabilities_permitted='1', capabilities_bounding='1', cgroup={}, interfaces=['lo','eth0'])
        for key, value in bad.items():
            doc, kernel, expected = self.fixture();kernel[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)

    def test_host_namespaces_or_unbounded_cpu_swap_or_oom_refuse(self):
        for key in ('net', 'pid', 'ipc'):
            doc, kernel, expected = self.fixture();kernel['namespaces'][key] = expected['host_namespaces'][key]
            with self.subTest(key=key), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)
        for key, value in (('cpu.max','max 100000'), ('cpu.max','200000 100000'),
                ('memory.max','max'), ('memory.swap.max','1'), ('pids.max','max'), ('oom_kill',1)):
            doc, kernel, expected = self.fixture();kernel['cgroup'][key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)

    def test_no_undeclared_or_mutable_canonical_mount(self):
        for action in ('rw_canonical', 'source_drift', 'duplicate', 'extra', 'volume'):
            doc, kernel, expected = self.fixture()
            if action == 'rw_canonical':doc['Mounts'][1]['RW'] = True
            if action == 'source_drift':doc['Mounts'][0]['Source'] = '/other/source.zip'
            if action == 'duplicate':doc['Mounts'][1] = copy.deepcopy(doc['Mounts'][0])
            if action == 'extra':doc['Mounts'].append(dict(Type='bind',Destination='/tmp',Source='/host',RW=True))
            if action == 'volume':doc['Mounts'][0]['Type'] = 'volume'
            with self.subTest(action=action), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)

    def test_missing_or_malformed_evidence_never_becomes_an_implicit_pass(self):
        for section, key, value in (('document', 'HostConfig', None),
                ('document','Mounts',[None,None,None]), ('kernel','namespaces',None),
                ('kernel','cgroup',None)):
            doc, kernel, expected = self.fixture()
            (doc if section == 'document' else kernel)[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):
                execution_evidence(doc, kernel, **expected)


class ReleaseInputTests(unittest.TestCase):
    def options(self):
        return dict(required_dataset_ids=['okx_rfq_public_executions_v1', 'okx_nitro_market_history_v1'],
            pending_rows=0, pending_reservations=0, paused_series=0,
            cycle=dict(status='COMPLETE_FINITE_WINDOW', missing_buckets=0, revisions=0,
                complete_through_ms=600000), heartbeat=dict(status='PASS_FINITE_PILOT_HEARTBEAT'))

    def manifest(self):
        return dict(status='pass', datasets=[dict(dataset_id=name) for name in self.options()['required_dataset_ids']])

    def test_source_readiness_never_implies_publication_timer_liveness_or_advance(self):
        result = release_inputs(self.manifest(), **self.options())
        self.assertEqual(result['status'], 'SOURCE_GATES_READY_ACTUAL_COMMISSIONING_REQUIRED')
        for key in ('commissioned', 'permanent_updater', 'frontier_advanced', 'publication_authorized'):
            self.assertFalse(result[key])

    def test_draft_unpublished_nonbook_and_duplicate_ids_fail_closed(self):
        manifest = self.manifest();manifest['status'] = 'draft'
        self.assertIn('CANONICAL_RELEASE_NOT_ACCEPTED', release_inputs(manifest, **self.options())['issues'])
        options = self.options();options['required_dataset_ids'].append('okx_nonbook_history_v1')
        self.assertIn('REQUIRED_DATASET_UNPUBLISHED', release_inputs(self.manifest(), **options)['issues'])
        manifest = self.manifest();manifest['datasets'] *= 2
        with self.assertRaisesRegex(QualificationError, 'DUPLICATE_DATASET'):
            release_inputs(manifest, **self.options())

    def test_pending_raw_network_reservation_and_revision_never_silently_clear(self):
        for key in ('pending_rows', 'pending_reservations', 'paused_series'):
            options = self.options();options[key] = 1
            self.assertEqual(release_inputs(self.manifest(), **options)['status'], 'BLOCKED')
        options = self.options();options['cycle']['revisions'] = 1
        self.assertIn('SOURCE_REVISION_QUARANTINE', release_inputs(self.manifest(), **options)['issues'])

    def test_empty_gap_cap_and_stale_heartbeat_do_not_offer_a_frontier(self):
        for status in ('SOURCE_EMPTY_UNRESOLVED', 'GAPS_BLOCK_WATERMARK', 'FINITE_BUDGET_STOP_NOT_COMPLETE'):
            options = self.options();options['cycle'].update(status=status, complete_through_ms=None)
            self.assertEqual(release_inputs(self.manifest(), **options)['status'], 'BLOCKED')
        options = self.options();options['heartbeat']['status'] = 'BLOCKED'
        self.assertIn('HEARTBEAT_STALE_STOPPED_OR_BUDGET_BLOCKED',
            release_inputs(self.manifest(), **options)['issues'])

    def test_reuse_existing_overlap_gap_and_rfq_cursor_rules(self):
        request = incremental_window('bars', 'ETH-USDT', complete_through_ms=600000,
            now_ms=1200000, retention_start_ms=0, max_span_ms=600000)
        self.assertEqual((request.start_ms, request.end_ms), (300000, 900000))
        missing = gap_windows(HistoryRequest('index','ETH-USD',0,180000), [0,120000])
        self.assertEqual([(item.start_ms,item.end_ms) for item in missing], [(60000,120000)])
        boundary = rfq_boundary([dict(blockTdId='101'),dict(blockTdId='99')], '100')
        self.assertEqual((boundary['next_cursor'],boundary['newer_ids']), ('99',1))
        with self.assertRaises(RfqBoundary):rfq_boundary([dict(blockTdId='100')], '100')


class ReusedOutageGateTests(unittest.TestCase):
    def test_existing_gate_pauses_and_recovers_without_new_registry_or_counters(self):
        from unittest.mock import patch
        samples = iter([dict(healthy=False,reasons=['MONITOR_TIME_NOT_FRESH']),
            dict(healthy=True,reasons=[])])
        events, guards, sleeps = [], [], []
        gate = MonitorGate(Path('/synthetic/monitor'), events.append, now=lambda:0,
            monotonic=lambda:0, sleep=sleeps.append, patience=30, poll=10)
        with patch('collectors.okx.core30.monitor_health', side_effect=lambda *args:next(samples)):
            gate.wait(lambda:guards.append(True))
        self.assertEqual([item['event'] for item in events], ['MONITOR_PAUSED','MONITOR_RECOVERED'])
        self.assertEqual(len(guards),2);self.assertEqual(sleeps,[10])

    def test_existing_gate_persistent_outage_stops_and_preserves_hard_guard(self):
        from unittest.mock import patch
        events, guards = [], []
        ticks = iter([0,0,30])
        gate = MonitorGate(Path('/synthetic/monitor'),events.append,now=lambda:0,
            monotonic=lambda:next(ticks),sleep=lambda delay:None,patience=30,poll=10)
        with patch('collectors.okx.core30.monitor_health',return_value=dict(healthy=False,reasons=['STALE'])):
            with self.assertRaises(ArchiveError):gate.wait(lambda:guards.append(True))
        self.assertEqual([item['event'] for item in events], ['MONITOR_PAUSED','MONITOR_TIMEOUT'])
        self.assertEqual(len(guards),2)

    def test_pilot_heartbeat_stale_then_fresh_still_needs_actual_liveness(self):
        progress = dict(updated_at='1970-01-01T00:00:01+00:00',status='RUNNING',requests={},
            network_charged=0,remaining_unmaterialized=0)
        kw = dict(original_started_ms=0,history_seconds=3600,live_seconds=7200,
            request_caps={'rfq':10},network_cap=1000,output_cap=100*1024**2,actual_output_bytes=0)
        stale = assess(progress,now_ms=200000,**kw)
        self.assertIn('HEARTBEAT_STALE_OR_FUTURE',stale['issues'])
        fresh = assess(progress,now_ms=1000,**kw)
        self.assertEqual(fresh['status'],'PASS_FINITE_PILOT_HEARTBEAT')
        self.assertIn('INDEPENDENT_CONTAINER_INSPECT',fresh['process_liveness'])
        self.assertFalse(fresh['permanent_updater'])


if __name__ == '__main__':
    unittest.main()
