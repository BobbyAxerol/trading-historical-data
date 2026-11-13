"""Tiny synthetic receipt/stat checks; ZIP/Parquet payloads are NOT audited."""
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_t1_capture import PROFILES
from collectors.okx.supplement_plan import START,END
from tools.okx_overnight import a1_inventory as inventory


class A1InventoryTests(unittest.TestCase):
    def fixture(self,root):
        tasks=[];refs=[];(root/'download/blobs').mkdir(parents=True)
        for group in sorted(inventory.GROUPS):
            module,kind,scope=group.split('/')
            for day in range(31):
                key=hashlib.sha256(f'{group}/{day}'.encode()).hexdigest()
                item=dict(logical_file_key=key,module=module,inst_type=kind,scope=scope,
                    filename=key+'.zip',bucket_ms=START-8*3600000+day*86400000)
                tasks.append(item);folder=root/'numeric'/key;folder.mkdir(parents=True)
                (folder/'part-00000.parquet').write_bytes(b'pqt')
                (folder/'events.sqlite').write_bytes(b'db')
                # NOT a real ZIP. This checker does only metadata; acceptance
                # and source hash/CRC remain mandatory separate gates.
                raw=b'zip-'+key.encode();digest=hashlib.sha256(raw).hexdigest()
                (root/'download/blobs'/(digest+'.zip')).write_bytes(raw)
                report=dict(status='ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE',
                    source=dict(item,content_sha256=digest),profile=asdict(PROFILES[module]),
                    profile_sha256=PROFILES[module].sha256,numeric_profile=NONBOOK_NUMERIC_PROFILE,
                    all_source_rows_validated=True,members=[dict(crc_eof_checked=True)],
                    window=dict(start_ms=START,end_ms=END),selected_rows=2,same_value_duplicate_rows=0,
                    conflicting_revision_rows=0,parts=[dict(path='part-00000.parquet',rows=2,bytes=3,sha256='a'*64)],
                    private_ledger_bytes=2,raw_bytes=len(raw),raw_sha256=digest,
                    consumer_released=False,raw_deleted=0)
                body=json.dumps(report).encode();(folder/'candidate.json').write_bytes(body)
                refs.append(dict(logical_file_key=key,candidate_relative='numeric/'+key,
                    report_sha256=hashlib.sha256(body).hexdigest(),rows=2,parts=1,duplicates=0,conflicting_revisions=0))
        original=dict(tasks=tasks,pilot_file_keys=[tasks[n*31]['logical_file_key'] for n in range(8)])
        by_key={r['logical_file_key']:r for r in refs}
        order=original['pilot_file_keys']+[t['logical_file_key'] for t in tasks if t['logical_file_key'] not in original['pilot_file_keys']]
        result=dict(files=[by_key[k] for k in order])
        ready=dict(status='N02_READY_TO_BIND_METADATA_NOT_ACCEPTANCE',files=248,consumer_released=False)
        return original,result,ready

    def test_clean_gate_required_before_any_metadata(self):
        with self.assertRaisesRegex(QualificationError,'ACTUAL_CLEAN248'):
            inventory.bind(Path('/missing/never-created'),{}, {},dict(status='RUNNING'),guard=lambda:None)

    def test_248_metadata_deterministic_bounded_sample_no_acceptance_claim(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root)
            report=inventory.bind(root,original,result,ready,guard=lambda:None)
            self.assertEqual((report['measurement_parts'],report['measurement_rows']),(8,16))
            self.assertEqual((report['parquet_rows'],report['parquet_parts']),(496,248))
            self.assertEqual(set(report['measurement']),inventory.GROUPS)
            self.assertEqual(report['payload_read_bytes'],0)
            self.assertFalse(report['source_accepted']);self.assertFalse(report['consumer_released'])
            self.assertTrue(all(g['files']==31 for g in report['groups'].values()))
            self.assertEqual(report,inventory.bind(root,original,result,ready,guard=lambda:None))

    def test_unpinned_receipt_and_metadata_cap_fail(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root)
            with self.assertRaisesRegex(QualificationError,'METADATA_CAP'):
                inventory.bind(root,original,result,ready,guard=lambda:None,metadata_cap=1)
            result['files'][0]['report_sha256']='0'*64
            with self.assertRaisesRegex(QualificationError,'RECEIPT_PIN'):
                inventory.bind(root,original,result,ready,guard=lambda:None)

    def test_legacy_receipt_without_optional_numeric_profile_keeps_exact_legacy_contract(self):
        from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root);ref=result['files'][0]
            path=root/ref['candidate_relative']/'candidate.json'
            report=json.loads(path.read_bytes());report.pop('numeric_profile')
            body=json.dumps(report).encode();path.write_bytes(body)
            ref['report_sha256']=hashlib.sha256(body).hexdigest()
            bound=inventory.bind(root,original,result,ready,guard=lambda:None)
            self.assertEqual(bound['parquet_rows'],496)
            self.assertFalse(bound['source_accepted'])
            self.assertEqual(inventory.LEGACY_NUMERIC_PROFILE,LEGACY_NUMERIC_PROFILE)

    def test_remaining_slots_weight_larger_group_with_same16part_ceiling(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root);ref=result['files'][0]
            base=root/ref['candidate_relative'];report=json.loads((base/'candidate.json').read_bytes())
            for ordinal in range(1,10):
                name=f'part-{ordinal:05d}.parquet';(base/name).write_bytes(b'pqt')
                report['parts'].append(dict(path=name,rows=100,bytes=3,sha256='a'*64))
            report['selected_rows']=902;body=json.dumps(report).encode();(base/'candidate.json').write_bytes(body)
            ref.update(rows=902,parts=10,report_sha256=hashlib.sha256(body).hexdigest())
            actual=inventory.bind(root,original,result,ready,guard=lambda:None)
            counts=sorted(len(entry['parts']) for entry in actual['measurement'].values())
            self.assertEqual(counts,[1,1,1,1,1,1,1,9])
            self.assertEqual(actual['measurement_parts'],16)
            self.assertLessEqual(actual['measurement_rows'],65536)

    def test_changed_part_size_or_symlink_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root)
            path=root/result['files'][0]['candidate_relative']/'part-00000.parquet'
            path.write_bytes(b'changed')
            with self.assertRaisesRegex(QualificationError,'SIZE_DEVICE'):
                inventory.bind(root,original,result,ready,guard=lambda:None)
            path.unlink();path.symlink_to(root/'download')
            with self.assertRaisesRegex(QualificationError,'PHYSICAL_FILE'):
                inventory.bind(root,original,result,ready,guard=lambda:None)

    def test_incomplete_or_duplicate_order_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root)
            result['files'][-1]=result['files'][0]
            with self.assertRaisesRegex(QualificationError,'ORDERED248'):
                inventory.bind(root,original,result,ready,guard=lambda:None)

    def test_mixed_batch_measurement_selects_group_not_whole65536_shard(self):
        from collectors.okx.nonbook_input import BATCH_STATUS,BATCH_TRANSPORT,measurement_key
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,result,ready=self.fixture(root);ref=result['files'][0]
            base=root/ref['candidate_relative'];report=json.loads((base/'candidate.json').read_bytes())
            report.update(status=BATCH_STATUS,transport_profile=BATCH_TRANSPORT,selected_rows=65536)
            report['parts'][0].update(rows=65536,row_groups=16,row_group_rows=[4096]*16)
            body=json.dumps(report).encode();(base/'candidate.json').write_bytes(body)
            ref.update(rows=65536,report_sha256=hashlib.sha256(body).hexdigest())
            actual=inventory.bind(root,original,result,ready,guard=lambda:None)
            self.assertEqual(actual['measurement_rows'],4096+7*2)
            entries=[entry for entry in actual['measurement'].values() if entry['artifact']['report_sha256']==ref['report_sha256']]
            chosen=entries[0]['parts'][0]
            self.assertEqual(measurement_key(ref['report_sha256'],chosen),
                (ref['report_sha256'],chosen['path'],0))
            self.assertEqual(actual['payload_read_bytes'],0)


if __name__=='__main__':unittest.main()
