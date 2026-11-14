"""Actual Arrow fixtures: run ONLY in the normal heavy slot/pinned image.

These generated parts do not audit the live V06 journal or certify its writer.
"""
import hashlib
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import MINUTE
from collectors.okx.venue_journal import schema
from collectors.okx.venue_page_acceptance import read_and_audit_page
from tests.test_okx_venue_page_acceptance import STAMP, fixture


class CodecTests(unittest.TestCase):
    def call(self, values, *, mutate=lambda table:table, row_group_size=4096):
        import pyarrow as pa
        import pyarrow.parquet as pq
        raw,rows,page,request=values
        table=mutate(pa.Table.from_pylist(rows,schema=schema()))
        out=pa.BufferOutputStream()
        pq.write_table(table,out,compression='zstd',row_group_size=row_group_size)
        part=out.getvalue().to_pybytes();page=dict(page,part_sha=hashlib.sha256(part).hexdigest())
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/page['binding']).mkdir()
            (root/page['raw_path']).write_bytes(raw);(root/page['part_path']).write_bytes(part)
            before={p.name:(p.stat().st_size,p.stat().st_mtime_ns,p.stat().st_ino)
                for p in (root/page['binding']).iterdir()}
            charged=[]
            result=read_and_audit_page(root,page,request,guard=lambda:None,
                charge=lambda kind,size:charged.append((kind,size)),terminal_guard=lambda:None)
            self.assertEqual(before,{p.name:(p.stat().st_size,p.stat().st_mtime_ns,p.stat().st_ino)
                for p in (root/page['binding']).iterdir()})
            self.assertEqual([v for k,v in charged if k=='read_bytes'],[len(raw),len(part)])
            self.assertEqual(len([1 for k,v in charged if k=='decode_bytes']),1)
            return result

    def test_actual_minute_exact_arrow_roundtrip_and_single_read(self):
        self.assertEqual(self.call(fixture())['written_rows'],1)

    def test_actual_metric_decimal_amount24_roundtrip(self):
        values=fixture(kind='open_interest',records=[[str(STAMP),'10','.100000000000000000000001','300']])
        result=self.call(values)
        self.assertEqual(str(result['normalized_source_rows'][0]['sum_open_interest']),
            '0.100000000000000000000001')

    def test_wrong_schema_metadata_is_not_accepted_on_matching_content_hash(self):
        with self.assertRaisesRegex(QualificationError,'PHYSICAL_SCHEMA'):
            self.call(fixture(),mutate=lambda t:t.replace_schema_metadata(None))

    def test_multiple_row_groups_are_not_silently_materialized(self):
        values=fixture(records=[[str(STAMP+i*MINUTE),'3','4','2','3','10','1','3','1'] for i in (2,1)])
        with self.assertRaisesRegex(QualificationError,'PHYSICAL_SCHEMA'):
            self.call(values,row_group_size=1)


if __name__=='__main__':unittest.main()
