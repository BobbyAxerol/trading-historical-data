"""Synthetic archive/guard tests for bounded supplementary forensics."""
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from collectors.okx.b3_inspection import BoundedExpanded, inspect
from collectors.okx.b3_confirm import requests
from collectors.okx.catalog import validate_catalog_request
from collectors.okx.client import BudgetExceeded


class TestFairInspection(unittest.TestCase):
    def make_archive(self, folder, rows, member_count=1):
        path=Path(folder)/"test.tar.gz"
        with tarfile.open(path,"w:gz") as tar:
            for index in range(member_count):
                ident=f"ETH-USD-261101-{2000+index*50}-C"
                raw=b"".join((json.dumps(dict(row,instId=ident))+"\n").encode() for row in rows)
                member=tarfile.TarInfo(ident+"-L2orderbook-400lv-2026-11-01.data");member.size=len(raw)
                tar.addfile(member,io.BytesIO(raw))
        item={"filename":"test.tar.gz","raw_sha256":hashlib.sha256(path.read_bytes()).hexdigest(),"day":"2026-11-01","inst_type":"OPTION"}
        return path,item

    def row(self, quantity="1",timestamp="1793491200000"):
        return {"action":"snapshot","ts":timestamp,"asks":[["0.1",quantity,"1"]],"bids":[]}

    def test_bounded_reader_never_consumes_byte_past_cap(self):
        raw=io.BytesIO(b"123456");reader=BoundedExpanded(raw,5)
        self.assertEqual(reader.read(100),b"12345")
        with self.assertRaises(BudgetExceeded):reader.read(1)
        self.assertEqual(raw.tell(),5)

    def test_later_snapshot_state_change_not_declared_missing_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            path,item=self.make_archive(tmp,[self.row(),self.row("2","1793491201000")])
            report=inspect(path,item,expanded_max=1024**2,member_records=10)
            self.assertTrue(report["gzip_crc_verified"])
            self.assertEqual(report["shape_errors"],0)
            self.assertFalse(report["mismatch_alone_proves_missing_updates"])
            self.assertFalse(report["production_replay_qualified"])

    def test_member_budget_fairness_inspects_all_members_not_first_member_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path,item=self.make_archive(tmp,[self.row()]*10,member_count=6)
            report=inspect(path,item,expanded_max=1024**2,member_records=2)
            self.assertEqual(report["inspected_members"],6)
            self.assertEqual(report["records"],12)
            self.assertTrue(report["tar_inventory_complete"])
            self.assertFalse(any(x["full_member_parsed"] for x in report["members"]))

    def test_cap_stop_is_partial_not_successful_crc(self):
        with tempfile.TemporaryDirectory() as tmp:
            path,item=self.make_archive(tmp,[self.row()]*100,member_count=3)
            report=inspect(path,item,expanded_max=20*1024,member_records=2)
            self.assertFalse(report["gzip_crc_verified"])
            self.assertIsNotNone(report["terminal_stop"])
            self.assertLessEqual(report["expanded_bytes_read"],20*1024)
            self.assertFalse(report["production_replay_qualified"])

    def test_confirmation_queries_keep_fixed_approved_dates_and_no_downloads(self):
        plan=requests();self.assertEqual(len(plan),6)
        for r in plan:
            validate_catalog_request(r["params"])
            self.assertEqual(r["params"]["module"],"4")
            self.assertEqual(r["params"]["dateAggrType"],"daily")


if __name__=="__main__":unittest.main()
