import copy
import hashlib
import unittest

from collectors.okx.catalog import QualificationError, bucket_ms
from collectors.okx.nonbook_archive_plan import plan_nonbook_archives, SCOPES
from collectors.okx.supplement_plan import START, END, archive_buckets


class NonbookArchivePlanTests(unittest.TestCase):
    def documents(self):
        docs = []
        for module, scopes in SCOPES.items():
            for kind, scope in scopes:
                files = []
                for day in archive_buckets(START, END, module=module):
                    key = hashlib.sha256(str((module,kind,scope,day)).encode()).hexdigest()
                    files.append(dict(module=module, inst_type=kind, scope=scope,
                        bucket_ms=int(bucket_ms(str(day), module)), filename=scope+str(day)+".zip",
                        logical_file_key=key, estimated_size_mb="1.25", content_sha256=None,
                        source_status="CATALOG_LISTED_NOT_DOWNLOADED"))
                docs.append(dict(request=dict(params=dict(module=module)),result=dict(files=files)))
        return docs

    def test_exact_248_files_eight_pilot_and_no_source_authority(self):
        result = plan_nonbook_archives(self.documents())
        self.assertEqual(result["file_count"],248)
        self.assertEqual(len(result["pilot_file_keys"]),8)
        self.assertEqual(result["file_dates"],["2026-10-05","2026-11-04"])
        self.assertEqual(result["estimated_compressed_mb"],"310.00")
        self.assertEqual(result["orderbook_downloads"],0)
        self.assertEqual(result["raw_deleted"],0)
        self.assertEqual(result["core_ohlcv_redownloads"],0)
        self.assertFalse(result["consumer_released"])
        self.assertFalse(result["permanent_updater"])
        self.assertIn("NOT_EXECUTION_AUTHORITY",result["status"])

    def test_missing_duplicate_changed_dates_and_content_state_fail_closed(self):
        original = self.documents()
        cases = []
        missing = copy.deepcopy(original);missing[0]["result"]["files"].pop();cases.append(missing)
        duplicate = copy.deepcopy(original);duplicate[0]["result"]["files"].append(duplicate[0]["result"]["files"][0]);cases.append(duplicate)
        outside = copy.deepcopy(original);outside[0]["result"]["files"][0]["bucket_ms"]-=86400000;cases.append(outside)
        changed = copy.deepcopy(original);changed[0]["result"]["files"][0]["content_sha256"]="a"*64;cases.append(changed)
        for documents in cases:
            with self.subTest(documents=cases.index(documents)),self.assertRaises(QualificationError):
                plan_nonbook_archives(documents)

    def test_unrelated_module_cannot_expand_packet(self):
        documents = self.documents()
        documents.append(dict(request=dict(params=dict(module="4")),result=dict(files=[dict(not_a_file=True)])))
        self.assertEqual(plan_nonbook_archives(documents)["file_count"],248)


if __name__ == "__main__":
    unittest.main()
