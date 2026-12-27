"""Tiny synthetic receipt fixtures; no runtime/data acceptance or IO authority."""
import copy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.history_ingest import encoded
from tests import test_okx_dr2_release_handoff as predecessor
from tools.okx_overnight import dr3_release_handoff as h


class DR3HandoffTests(unittest.TestCase):
    def fixture(self):
        values, actual = predecessor.DR2HandoffTests().fixture()
        d = h.d
        a, reg = values['activation.json'], values['registration.json']
        a.update(packet=d.PACKET, caps=d.CAPS, started_epoch=d.STARTED, deadline_epoch=d.DEADLINE)
        a['retained'].update(norm_receipts=d.NORM_RECEIPTS, cpu_seconds_debit=33428.852766,
            spent_read_lower_bound=703834662837,
            allocations=dict(temp_bytes=23830142976, output_bytes=495390720))
        reg.update(packet=d.PACKET, caps=d.CAPS, deadline_epoch=d.DEADLINE,
            activation_sha256=h.common.digest(encoded(a)),
            cpu_seconds_debit=a['retained']['cpu_seconds_debit']+d.PREP_CPU+d.CONTROL_CPU,
            read_bytes_debit=d.PREP_READ+d.CONTROL_READ,
            retained_temp_debit=a['retained']['allocations']['temp_bytes'],
            retained_output_debit=a['retained']['allocations']['output_bytes'])
        actual['Id'] = values['launch.json']['container_id'] = h.CONTAINER_ID
        actual['Config']['Cmd'] = d.bootstrap(a['source_zip_sha256'])
        actual['Mounts'].append(dict(Type='bind', Source='/fixture/dr2', Destination='/dr2', RW=False))
        values['start.json']['command'] += ['--mount','type=bind,src=/fixture/dr2,dst=/dr2,readonly']
        values['out/fixtures.json']['tests_run'] = 210
        for name, pending in (('out/initial-fit.json', values['original-proof.json']['rows']),
                ('out/prefix-fit.json', 0)):
            values[name].update(status='DR3_FINITE_REMAINING_FIT_NOT_ACCEPTANCE',
                pipeline_temp_hard_cap=d.PIPELINE_TEMP_CAP, pending_prefix_rows=pending,
                all_prefix_rows_still_checked=True, full_final_sort_still_required=True,
                projection_rebuilt=False)
        source = dict(a['source_sha256'])
        source.update({f'tools/synthetic-{i}.py':'c'*64 for i in range(111-len(source))})
        values['out/projection-reuse-proof.json'] = dict(
            status='QUALIFIED_S1_PROJECTION_REUSE_NOT_FULL_ACCEPTANCE',
            predecessor_packet=d.previous.PACKET, receipt_sha256=h.reuse.RECEIPT_PINS,
            projection_sha256=h.reuse.PROJECTION_PINS, source_sha256=source,
            source_zip_sha256='39018a0c38c1ab85ebbf6ab045a0f489538714ef8a6a2818a346bff8fe053299',
            projections=6, parts=66, rows=259206, full_nonbook_accepted=False,
            consumer_released=False, journal_rescanned=False, output_copied=False,
            successor_must_revalidate_every_row=True, successor_row_revalidation_completed=False,
            network_requests=0, raw_deleted=0)
        terminal = values['out/terminal.json']
        terminal.update(status=d.WORKER_SUCCESS, source_zip_sha256=a['source_zip_sha256'])
        completed = values['completion.json']
        completed.update(status=d.CONTROL_SUCCESS, container_id=h.CONTAINER_ID,
            retained_read_lower_bound=a['retained']['spent_read_lower_bound'])
        return values, actual

    def call(self, values, actual):
        raw = {k:encoded(v) for k,v in values.items()}
        return h.validate(raw, actual, startup_pins={k:h.common.digest(raw[k]) for k in h.STARTUP_PINS},
            original_proof_pin=h.common.digest(raw['original-proof.json']))

    def test_genuine_dr3_schema_has_own_ready_state_not_publication(self):
        v,a = self.fixture(); before = copy.deepcopy(v)
        ready = self.call(v,a)
        self.assertEqual(v,before)
        self.assertEqual(ready['status'],'DR3_SETTLED_METADATA_HANDOFF_READY_NOT_PUBLICATION')
        self.assertEqual(ready['source_rows'],145113167)
        self.assertEqual(ready['normalization_receipt_sha256'],h.d.NORM_RECEIPTS)
        self.assertEqual(len(ready['receipt_sha256']),len(h.REQUIRED))
        self.assertEqual(len(ready['remaining_gates']),5)
        for k in ('consumer_released','publication_authorized','manifest_changed',
                'source_payload_rehashed','new_db_full_row_comparison','actual_collection_attested'):
            self.assertFalse(ready[k])

    def test_production_pins_refuse_synthetic_green_receipts(self):
        v,a=self.fixture()
        with self.assertRaisesRegex(Exception,'AUTHENTIC_STARTUP'):
            h.validate({k:encoded(x) for k,x in v.items()},a)

    def test_legacy_success_or_partial_row_count_is_not_dr3_acceptance(self):
        for status in ('DR2_FULL_ACCEPTANCE_AND_BENCHMARK_PASS',
                'A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS','DR3_STOP_RETAINED_NO_RETRY'):
            v,a=self.fixture();v['out/terminal.json']['status']=status
            with self.subTest(status=status),self.assertRaises(Exception):self.call(v,a)
        v,a=self.fixture();v['out/terminal.json']['result']['acceptance']['source_rows']=27876073
        with self.assertRaises(Exception):self.call(v,a)

    def test_controller_completion_and_terminal_cannot_be_disagreed_or_forged(self):
        for change in ('missing','legacy','failure','different-worker','source'):
            v,a=self.fixture(); c=v['completion.json']
            if change=='missing':del v['completion.json']
            elif change=='legacy':c['status']='DR2_COMPLETE_PRIVATE_NOT_PUBLISHED'
            elif change=='failure':c['failure']={'reason':'FIT_STOP'}
            elif change=='different-worker':c['worker_terminal']=dict(c['worker_terminal'],failure={})
            else:v['out/terminal.json']['source_zip_sha256']='f'*64
            with self.subTest(change=change),self.assertRaises(Exception):self.call(v,a)

    def test_extra_dr2_mount_is_required_and_always_read_only(self):
        for change in ('absent','rw','duplicate','traversal','actual-rw'):
            v,a=self.fixture(); cmd=v['start.json']['command']
            if change=='absent':del cmd[-2:]
            elif change=='rw':cmd[-1]=cmd[-1].removesuffix(',readonly')
            elif change=='duplicate':cmd.extend(cmd[-2:])
            elif change=='traversal':cmd[-1]='type=bind,src=/fixture/../dr2,dst=/dr2,readonly'
            else:a['Mounts'][-1]['RW']=True
            with self.subTest(change=change),self.assertRaises(Exception):self.call(v,a)

    def test_actual_live_oom_restart_and_wrong_id_never_qualify(self):
        for change in ('Running','OOMKilled','Dead','Restarting','Paused','restart','id','exit'):
            v,a=self.fixture()
            if change=='restart':a['RestartCount']=1
            elif change=='id':a['Id']='f'*64
            elif change=='exit':a['State']['ExitCode']=1
            else:a['State'][change]=True
            with self.subTest(change=change),self.assertRaises(Exception):self.call(v,a)

    def test_old_cost_normalization_and_failed_preparation_never_refunded(self):
        for field,value in (('cpu_seconds_debit',32768.852766),
                ('spent_read_lower_bound',1),('norm_receipts',{}),
                ('older_read_tail','ZERO'),('allocations',dict(temp_bytes=0,output_bytes=0))):
            v,a=self.fixture();v['activation.json']['retained'][field]=value
            v['registration.json']['activation_sha256']=h.common.digest(encoded(v['activation.json']))
            with self.subTest(field=field),self.assertRaisesRegex(Exception,'NONREFUNDABLE'):self.call(v,a)
        v,a=self.fixture();v['registration.json']['cpu_seconds_debit']-=180
        with self.assertRaisesRegex(Exception,'NONREFUNDABLE'):self.call(v,a)

    def test_unknown_tail_deadline_and_controller_settlement_are_mandatory(self):
        for field,value in (('final_cpu_seconds_charged',89999),('final_read_bytes_charged',0),
                ('retained_read_lower_bound',0),('older_read_tail','ZERO'),
                ('finished_epoch',h.d.DEADLINE+1),('prior_budgets_reset',True)):
            v,a=self.fixture();v['completion.json'][field]=value
            with self.subTest(field=field),self.assertRaises(Exception):self.call(v,a)

    def test_partial_s1_reuse_proof_must_not_be_relabelled_as_full_acceptance(self):
        changes=dict(full_nonbook_accepted=True,successor_row_revalidation_completed=True,
            successor_must_revalidate_every_row=False,output_copied=True,journal_rescanned=True,
            receipt_sha256={},projection_sha256={},rows=1,parts=65,source_sha256={},
            source_zip_sha256='f'*64)
        for key,value in changes.items():
            v,a=self.fixture();v['out/projection-reuse-proof.json'][key]=value
            with self.subTest(key=key),self.assertRaises(Exception):self.call(v,a)

    def test_both_fit_stages_must_include_normalization_and_final_sort(self):
        for name in ('out/initial-fit.json','out/prefix-fit.json'):
            for key,value in (('status','RESUME_FINITE_FIT_PASS_NOT_ACCEPTANCE'),
                    ('pending_prefix_rows',1),('projection_rebuilt',True),
                    ('all_prefix_rows_still_checked',False),('full_final_sort_still_required',False),
                    ('blocking_resources',['cpu_seconds']),('pipeline_temp_hard_cap',104*h.d.GIB)):
                v,a=self.fixture();v[name][key]=value
                with self.subTest(name=name,key=key),self.assertRaisesRegex(Exception,'BOTH_REMAINING'):
                    self.call(v,a)

    def test_prefix_link_hash_and_no_fresh_comparison_claim_are_required(self):
        for key,value in (('prior_prefix_proof_sha256','f'*64),('original_comparison_stream_sha256','f'*64),
                ('new_db_full_row_comparison',True),('original_opened_for_write',True),
                ('source_prefix_revalidated_by_unchanged_pipeline',False),('rows',1)):
            v,a=self.fixture();v['out/prefix-proof.json'][key]=value
            with self.subTest(key=key),self.assertRaises(Exception):self.call(v,a)

    def test_candidate_gap_precision_quality_and_real_benchmark_remain_required(self):
        for change in ('gap','precision','quality','revisions','source','overlap','reference','benchmark'):
            v,a=self.fixture(); result=v['out/terminal.json']['result']; candidate=result['acceptance']
            if change=='gap':candidate['gap_buckets']=1
            elif change=='precision':candidate['numeric_profile']={}
            elif change=='quality':candidate['quality']=[]
            elif change=='revisions':candidate['conflicting_revisions']=1
            elif change=='source':v['out/source-hash-proof.json']['files'].pop()
            elif change=='overlap':result['native_overlaps'].pop()
            elif change=='reference':result['existing_reference']['coverage']['continuous_between_intervals']=True
            else:result['benchmark']['queries'].pop()
            result['candidate_sha256']=h.common.digest(encoded(candidate))
            with self.subTest(change=change),self.assertRaises(Exception):self.call(v,a)

    def test_live_exact_handle_waits_before_reading_nonexistent_path(self):
        result=h.observe('/does/not/exist',dict(Id=h.CONTAINER_ID,State=dict(Running=True)))
        self.assertEqual(result['status'],'WAIT_EXACT_DR3_WORKER_LIVE')
        self.assertEqual(result['metadata_read_bytes'],0)
        self.assertEqual(result['payload_reads'],0)
        self.assertFalse(result['restart_authorized'])

    def test_missing_terminal_metadata_preserves_state_without_retry(self):
        with tempfile.TemporaryDirectory() as root:
            result=h.observe(root,dict(Id=h.CONTAINER_ID,State=dict(Running=False)))
            self.assertEqual(list(Path(root).iterdir()),[])
        self.assertEqual(result['status'],'STOP_TERMINAL_RECEIPT_MISSING_RETAIN_NO_RETRY')
        self.assertFalse(result['publication_authorized'])

    def test_all_four_manifest_holders_must_be_terminal_never_accept_v06(self):
        actuals=[dict(Id=cid,State=dict(Running=False,Status='exited',Pid=0)) for cid in h.PIN_HOLDERS]
        for index in (0,3):
            active=copy.deepcopy(actuals);active[index]['State'].update(Running=True,Status='running',Pid=123)
            result=h.manifest_pin_holders(active)
            self.assertEqual(result['running_container_ids'],[h.PIN_HOLDERS[index]])
            self.assertFalse(result['manifest_write_allowed'])
        result=h.manifest_pin_holders(actuals)
        self.assertEqual(result['running_container_ids'],[])
        self.assertFalse(result['v06_data_accepted'])
        for bad in (actuals[:3],[actuals[0]]*4):
            with self.assertRaises(Exception):h.manifest_pin_holders(bad)


if __name__ == '__main__':unittest.main()
