"""Actual tiny released-reader -> full day index -> native footer fixtures."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from collectors.okx.numeric_archive import atomic_json,sha,table_for
from loaders.okx_derivative_books import DATASET_ID,native_profile,DerivativeBookReader
from loaders.okx_replay import CONTRACT,OkxArchiveError,BookReplayUnavailable
from storage_manifest import write_release_manifest
from tests.test_storage_manifest import manifest
from tools.okx_overnight import f3_payload_v2 as p

class PayloadV2Tests(unittest.TestCase):
    def setUp(self):
        import pyarrow.parquet as pq
        folder=tempfile.TemporaryDirectory();self.addCleanup(folder.cleanup);self.root=Path(folder.name)
        self.names=['ETH-USD-261127-2000-C','ETH-USD-261127-3000-P','ETH-USD-261127-4000-C'];refs=[]
        for n,start in enumerate((p.START,p.MIDNIGHT)):
            rows=[];members={}
            for ordinal,name in enumerate(self.names):
                rows.extend([[ordinal,i,name,0 if i==0 else 1,start+i,[(100000000,1000000000,1)],[(110000000,1000000000,1)]] for i in range(3)])
                members[name]=dict(status='PASS',ordinal=ordinal,first_ms=start,last_ms=start+2,
                    groups=[ordinal],snapshots=[dict(group=ordinal,local_row=0,ts_ms=start)])
            path=self.root/('chain'+str(n)+'.parquet');pq.write_table(table_for(rows),path,row_group_size=3,compression='zstd')
            day=self.root/('day'+str(n)+'.json');atomic_json(day,dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS',
                start_ms=start,end_ms=start+86400000,members=members,groups=[dict(rows=3) for _ in self.names],
                part=dict(path=path.name,bytes=path.stat().st_size,sha256=sha(path))))
            refs.append(dict(path=day.name,sha256=sha(day)))
        proof=self.root/'proof.json';atomic_json(proof,dict(status='NATIVE_ETH_DERIVATIVE_SOURCE_PASS',profile=native_profile()))
        bundle=self.root/'bundle.json';atomic_json(bundle,dict(status='PASS_NATIVE_ETH_DERIVATIVES',contract_version=CONTRACT,
            consumer_released=True,profile=native_profile(),qualification_reference=dict(path=proof.name,sha256=sha(proof)),
            instruments={name:dict(segments=refs) for name in self.names}))
        self.book=sha(bundle);release=manifest(contracts=['hmd-loader-v1',CONTRACT]);release['datasets'].append(dict(
            dataset_id=DATASET_ID,canonical_schema_version='okx.native_messages.numeric.v1',partition_layout_version='immutable-chain-member-index-v1',
            supported_loader_contract_versions=[CONTRACT],source_report_reference='proof.json',release_index_reference=dict(path=bundle.name,sha256=self.book)))
        write_release_manifest(self.root,release)
        self.cases=[dict(instrument=name,end_ms=p.MIDNIGHT+3) for name in self.names]

    def run_plan(self):
        charges=[]
        with patch.object(p,'BOOK',self.book):value=p.inspect_public(self.root,self.cases,guard=lambda:None,charge_decode=charges.append)
        return value,charges

    def test_complete_real_reader_path_accepts_lean_projection(self):
        value,charges=self.run_plan();self.assertEqual(value['unique_groups_decoded'],6)
        self.assertEqual([v['groups'] for v in value['cases']],[2,2,2]);self.assertEqual(charges,[8*p.MIB]*6)
        self.assertTrue(value['original_files_hashed']);self.assertFalse(value['consumer_released'])

    def test_real_reader_still_keeps_only_one_of_three_groups(self):
        with DerivativeBookReader.from_released(self.root,self.names[0],snapshot_id=self.book) as reader:
            self.assertEqual([len(doc['groups']) for _,doc,_ in reader.segments],[1,1])
        self.run_plan()

    def test_payload_tamper_still_fails_original_hash(self):
        with (self.root/'chain0.parquet').open('ab') as out:out.write(b'changed')
        with self.assertRaises(OkxArchiveError):self.run_plan()

    def test_index_tamper_never_waives_original_pin(self):
        with (self.root/'day0.json').open('ab') as out:out.write(b' ')
        with self.assertRaises(BookReplayUnavailable):self.run_plan()

if __name__=='__main__':unittest.main()
