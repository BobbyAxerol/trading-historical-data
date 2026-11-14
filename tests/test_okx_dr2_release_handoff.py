"""Tiny synthetic metadata only; no actual acceptance or publication grant."""
import copy
import tempfile
import unittest

from collectors.okx.history_ingest import encoded
from tests.test_okx_dr1_release_handoff import Dr1HandoffTests
from tools.okx_overnight import dr2_release_handoff as h


class DR2HandoffTests(unittest.TestCase):
    def fixture(self):
        old, actual = Dr1HandoffTests().fixture()
        d = h.d
        actual['Id'] = h.CONTAINER_ID
        actual['State']['Pid'] = 0
        actual['Config']['Cmd'] = h.bootstrap('a'*64)
        destinations = ['/source.zip','/activation.json','/registration.json','/out','/worker-tmp',
            '/old','/dr1','/cal','/t1','/s1','/manifest.json','/storage','/identity.json',
            '/policy.json','/monitor','/local-check']
        actual['Mounts'] = [dict(Type='bind',Source='/fixture'+dst,Destination=dst,
            RW=dst in {'/out','/worker-tmp'}) for dst in destinations]
        command = ['sudo','-n','docker','run']
        for m in actual['Mounts']:
            command += ['--mount','type=bind,src='+m['Source']+',dst='+m['Destination']
                +('' if m['RW'] else ',readonly')]
        prep = dict(applied_before_heavy_imports=True,
            enforced={'cpu.max':'200000 100000','memory.max':str(d.GIB),
                'memory.swap.max':'0','pids.max':'128'},
            measured_before_controller=dict(process_tree_cpu_seconds=2,process_io=dict(rchar=1024)))
        light = dict(applied_before_worker=True,memory_current_bytes=16*h.MIB,
            enforced={'cpu.max':'25000 100000','memory.max':str(256*h.MIB),
                'memory.swap.max':'0','pids.max':'64'})
        a = dict(packet=d.PACKET,caps=d.CAPS,started_epoch=d.STARTED,deadline_epoch=d.DEADLINE,
            max_starts=1,retries=0,prior_budgets_reset=False,
            independent_read_grant_bytes=d.CAPS['read_bytes'],source_zip_sha256='a'*64,
            source_sha256={name:'b'*64 for name in d.SEMANTICS},
            retained=dict(older_read_tail='UNKNOWN_NOT_REFUNDED',cpu_seconds_debit=30737.303335,
                spent_read_lower_bound=477031656667),
            preparation_profile=prep,controller_profile=light)
        reg = dict(packet=d.PACKET,caps=d.CAPS,deadline_epoch=d.DEADLINE,max_starts=1,
            activation_sha256=h.common.digest(encoded(a)),source_zip_sha256='a'*64,
            source_sha256=a['source_sha256'],host_netns='net:[100]',
            cpu_seconds_debit=a['retained']['cpu_seconds_debit']+d.PREP_CPU+d.CONTROL_CPU,
            read_bytes_debit=d.PREP_READ+d.CONTROL_READ)
        original = old['out/prefix-proof.json']
        original_pin = h.common.digest(encoded(original))
        proof = dict(status='AUTHENTIC_PREFIX_REUSED_IDENTICAL_BYTES_INPUTS_SEMANTICS',
            prior_prefix_proof_sha256=original_pin,rows=original['rows'],
            source_groups=original['source_groups'],input_inventory_sha256=d.old.OLD_INVENTORY,
            original_comparison_stream_sha256=original['exact_stream_sha256'],
            originals=original['originals'],semantic_pins=a['source_sha256'],
            source_prefix_revalidated_by_unchanged_pipeline=True,
            original_opened_for_write=False,new_db_full_row_comparison=False,consumer_released=False)
        fit = dict(status='RESUME_FINITE_FIT_PASS_NOT_ACCEPTANCE',blocking_resources=[],
            all_prior_costs_preserved=True,source_accepted=False,spill_completion_guaranteed=False,
            pipeline_temp_hard_cap=d.PIPELINE_TEMP_CAP,
            estimated_totals={k:10 for k in ('cpu_seconds','read_bytes','temp_bytes','output_bytes')})
        candidate = copy.deepcopy(old['out/terminal.json']['result']['acceptance'])
        candidate['quality'] = ['NO_IMPLIED_TRADE_MINUTE_CONTINUITY']
        result = copy.deepcopy(old['out/terminal.json']['result'])
        result['acceptance'] = candidate
        result['prefix_proof_sha256'] = h.common.digest(encoded(proof))
        result['candidate_sha256'] = h.common.digest(encoded(candidate))
        terminal = dict(status='DR2_FULL_ACCEPTANCE_AND_BENCHMARK_PASS',failure=None,
            result=result,cpu_seconds_charged=90000,read_bytes_charged=100*d.GIB,
            observed_resources=dict(temp_bytes=90*d.GIB,output_bytes=16*d.GIB),
            finished_epoch=d.DEADLINE-100,consumer_released=False)
        completed = dict(status='DR2_COMPLETE_PRIVATE_NOT_PUBLISHED',failure=None,
            container_id=h.CONTAINER_ID,start_consumed=True,worker_terminal=terminal,
            older_read_tail='UNKNOWN_NOT_REFUNDED',independent_read_grant_bytes=d.CAPS['read_bytes'],
            retained_read_lower_bound=a['retained']['spent_read_lower_bound'],
            prior_budgets_reset=False,consumer_released=False,network_requests=0,raw_deleted=0,
            preparation_profile=prep,controller_profile=light,
            controller=dict(process_tree_cpu_seconds=50,process_io=dict(rchar=1000)),
            final_cpu_seconds_charged=90000,final_read_bytes_charged=100*d.GIB,
            finished_epoch=d.DEADLINE-90)
        values = {'activation.json':a,'registration.json':reg,'start.json':dict(
            start_number=1,retries=0,command=command),'launch.json':dict(container_id=h.CONTAINER_ID),
            'out/kernel.json':old['out/kernel.json'],
            'out/profile.json':dict(passed=True,source_zip_sha256='a'*64),
            'out/fixtures.json':dict(passed=True,source_zip_sha256='a'*64,tests_run=169,skipped=0),
            'out/initial-fit.json':copy.deepcopy(fit),'out/prefix-fit.json':copy.deepcopy(fit),
            'out/source-hash-proof.json':old['out/source-hash-proof.json'],
            'original-proof.json':original,'out/prefix-proof.json':proof,'out/terminal.json':terminal,
            'completion.json':completed,'out/shadow/'+h.PREFIX+'/candidate.json':candidate}
        return values, actual

    def call(self, values, actual):
        raw = {k:encoded(v) for k,v in values.items()}
        return h.validate(raw,actual,startup_pins={k:h.common.digest(raw[k]) for k in h.STARTUP_PINS},
            original_proof_pin=h.common.digest(raw['original-proof.json']))

    def test_correct_dr2_handoff_never_forges_prior_pass_or_publication(self):
        values, actual = self.fixture(); before = copy.deepcopy(values)
        result = self.call(values, actual)
        self.assertEqual(values,before)
        self.assertEqual(result['status'],'DR2_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION')
        for key in ('publication_authorized','consumer_released','new_db_full_row_comparison',
                'source_payload_rehashed','manifest_changed'):
            self.assertFalse(result[key])
        self.assertEqual(len(result['remaining_gates']),5)

    def test_production_defaults_reject_synthetic_startup_pins(self):
        values,actual = self.fixture()
        with self.assertRaisesRegex(Exception,'AUTHENTIC_STARTUP'):
            h.validate({k:encoded(v) for k,v in values.items()},actual)

    def test_live_exact_worker_waits_without_opening_any_path(self):
        result = h.observe('/does/not/exist',dict(Id=h.CONTAINER_ID,State=dict(Running=True)))
        self.assertEqual(result['status'],'WAIT_EXACT_DR2_WORKER_LIVE')
        self.assertEqual(result['metadata_read_bytes'],0)
        self.assertFalse(result['restart_authorized'])

    def test_terminal_missing_receipts_preserves_state_and_does_not_restart(self):
        with tempfile.TemporaryDirectory() as root:
            result = h.observe(root,dict(Id=h.CONTAINER_ID,State=dict(Running=False)))
        self.assertEqual(result['status'],'STOP_TERMINAL_RECEIPT_MISSING_RETAIN_NO_RETRY')
        self.assertFalse(result['publication_authorized'])

    def test_all_three_manifest_pin_holders_must_be_terminal(self):
        actuals = [dict(Id=cid,State=dict(Running=False,Status='exited',Pid=0)) for cid in h.PIN_HOLDERS]
        actuals[-1]['State'].update(Running=True,Status='running',Pid=123)
        self.assertEqual(h.manifest_pin_holders(actuals)['running_container_ids'],[h.common.V06_CONTAINER_ID])
        actuals[-1]['State'].update(Running=False,Status='exited',Pid=0)
        result = h.manifest_pin_holders(actuals)
        self.assertFalse(result['manifest_write_allowed'])
        self.assertFalse(result['v06_data_accepted'])
        for bad in (actuals[:2],[actuals[0]]*3):
            with self.assertRaises(Exception):h.manifest_pin_holders(bad)

    def test_old_dr1_status_or_partial_candidate_is_not_dr2_completion(self):
        for field,value in (('status','A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'),
                ('failure',dict(reason='FIT_STOP'))):
            v,a=self.fixture();v['out/terminal.json'][field]=value
            with self.subTest(field=field),self.assertRaises(Exception):self.call(v,a)
        v,a=self.fixture();v['out/terminal.json']['result']['acceptance']['source_rows']=27876073
        with self.assertRaises(Exception):self.call(v,a)

    def test_oom_restart_profile_or_readwrite_original_refused(self):
        for key in ('OOMKilled','Running','Dead'):
            v,a=self.fixture();a['State'][key]=True
            with self.subTest(key=key),self.assertRaises(Exception):self.call(v,a)
        v,a=self.fixture();a['RestartCount']=1
        with self.assertRaises(Exception):self.call(v,a)
        v,a=self.fixture();next(m for m in a['Mounts'] if m['Destination']=='/old')['RW']=True
        with self.assertRaisesRegex(Exception,'PINNED_MOUNTS'):self.call(v,a)

    def test_prefix_reuse_is_not_new_comparison_and_must_bind_old_hashes(self):
        for field,value in (('new_db_full_row_comparison',True),
                ('prior_prefix_proof_sha256','f'*64),('original_comparison_stream_sha256','e'*64),
                ('source_prefix_revalidated_by_unchanged_pipeline',False),('rows',1)):
            v,a=self.fixture();v['out/prefix-proof.json'][field]=value
            with self.subTest(field=field),self.assertRaises(Exception):self.call(v,a)

    def test_initial_or_prefix_fit_stop_blocks_even_green_final_status(self):
        for name in ('out/initial-fit.json','out/prefix-fit.json'):
            v,a=self.fixture();v[name]['blocking_resources']=['temp_bytes']
            with self.subTest(name=name),self.assertRaisesRegex(Exception,'DURABLE_INITIAL'):self.call(v,a)

    def test_costs_cannot_be_refunded_or_settled_above_caps(self):
        for field,value in (('final_cpu_seconds_charged',89999),
                ('final_read_bytes_charged',1),('prior_budgets_reset',True),
                ('retained_read_lower_bound',0),('finished_epoch',h.d.DEADLINE+1)):
            v,a=self.fixture();v['completion.json'][field]=value
            with self.subTest(field=field),self.assertRaises(Exception):self.call(v,a)

    def test_preparation_cannot_be_mislabelled_as_lightweight(self):
        v,a=self.fixture();v['activation.json']['preparation_profile']['applied_before_heavy_imports']=False
        v['registration.json']['activation_sha256']=h.common.digest(encoded(v['activation.json']))
        with self.assertRaisesRegex(Exception,'PREPARATION_AND_LIGHTWEIGHT'):self.call(v,a)

    def test_source_overlap_reference_and_benchmark_are_required(self):
        for change in ('source','overlap','reference','benchmark','cursor'):
            v,a=self.fixture();result=v['out/terminal.json']['result']
            if change=='source':v['out/source-hash-proof.json']['files'].pop()
            if change=='overlap':result['native_overlaps'].pop()
            if change=='reference':result['existing_reference']['coverage']['continuous_between_intervals']=True
            if change=='benchmark':result['benchmark']['queries'].pop()
            if change=='cursor':result['benchmark']['queries'][0]['cursor_resume_tested']=False
            with self.subTest(change=change),self.assertRaises(Exception):self.call(v,a)


if __name__ == '__main__':
    unittest.main()
