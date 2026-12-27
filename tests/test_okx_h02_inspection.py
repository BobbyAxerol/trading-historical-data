"""Offline forensic inspector tests. Payloads synthetic, never venue proof."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.client import BudgetExceeded, validate_public_request
from collectors.okx.inspection import ExpandedReader, Hypotheses, inspect_tar, native_record
from collectors.okx.supplement import requests_for
from collectors.okx.qualification import require_unused_capture


def record(action="snapshot", asks=None, bids=None, ts="1735776000000"):
    return {"instId": "BETH-ETH", "action": action, "ts": ts,
            "asks": [["1.01", "2", "1"]] if asks is None else asks,
            "bids": [["1", "3", "1"]] if bids is None else bids}


class TestNativeProfile(unittest.TestCase):
    def test_real_public_fixture_hashes_and_native_field_profiles(self):
        path = Path(__file__).with_name("okx_h02_real_public_fixtures.json")
        fixture = json.loads(path.read_bytes())
        self.assertEqual(fixture["classification"], "REAL_PUBLIC_MARKET_DATA_EXCERPTS_NOT_FULL_REPLAY_PROOF")
        self.assertEqual(len(fixture["records"]), 6)
        for excerpt in fixture["records"]:
            line = excerpt["exact_utf8_line"].encode()
            self.assertEqual(hashlib.sha256(line).hexdigest(), excerpt["exact_line_sha256"])
            row = json.loads(line)
            self.assertEqual(native_record(row, row["instId"])["action"], row["action"])

    def test_trailing_snapshot_padding_is_not_liquidity(self):
        row = record(asks=[["1.01", "2", "1"], ["0", "0.0", "0"]])
        result = native_record(row, "BETH-ETH")
        self.assertEqual(result["padding"], 1)
        self.assertEqual(len(result["asks"]), 1)

    def test_padding_not_allowed_in_update_or_before_real_level(self):
        for row in [record("update", asks=[["0", "0", "0"]]),
                    record(asks=[["0", "0", "0"], ["1", "1", "1"]]),
                    record(asks=[["0", "1", "0"]])]:
            with self.assertRaises(QualificationError):
                native_record(row, "BETH-ETH")

    def test_unknown_duplicate_unsorted_nonfinite_and_inconsistent_zero(self):
        bad = [record(asks=[["1.02", "1", "1"], ["1.01", "1", "1"]]),
               record(asks=[["1", "1", "1"], ["1", "2", "1"]]),
               record("update", asks=[["1", "0", "1"]]), record(asks=[["NaN", "1", "1"]])]
        row = record(); row["seqId"] = "1"; bad.append(row)
        for row in bad:
            with self.assertRaises(QualificationError):
                native_record(row, "BETH-ETH")

    def test_hypotheses_discriminate_absolute_from_additive_and_ignored_zero(self):
        state = Hypotheses()
        for row in [record(), record("update", asks=[["1.01", "4", "2"]], bids=[]),
                    record("update", asks=[], bids=[["1", "0", "0"]]),
                    record(asks=[["1.01", "4", "2"]], bids=[])]:
            state.accept(native_record(row, "BETH-ETH"))
        self.assertEqual(state.metrics["absolute_delete_zero_full_state_matches"], 1)
        self.assertEqual(state.metrics["additive_delete_zero_full_state_matches"], 0)
        self.assertEqual(state.metrics["absolute_ignore_zero_full_state_matches"], 0)

    def test_empty_update_is_not_clear_all_and_incomplete_bootstrap_counted(self):
        state = Hypotheses()
        state.accept(native_record(record("update", asks=[], bids=[]), "BETH-ETH"))
        self.assertEqual(state.metrics["updates_before_snapshot"], 1)
        for row in [record(), record("update", asks=[], bids=[]), record()]:
            state.accept(native_record(row, "BETH-ETH"))
        self.assertEqual(state.metrics["absolute_delete_zero_full_state_matches"], 1)


class TestTarBounds(unittest.TestCase):
    def archive(self, folder, name, raw, kind=tarfile.REGTYPE):
        path = Path(folder) / "sample.tar.gz"
        with tarfile.open(path, "w:gz") as tar:
            info = tarfile.TarInfo(name); info.type = kind
            if kind == tarfile.REGTYPE:
                info.size = len(raw); tar.addfile(info, io.BytesIO(raw))
            else:
                info.linkname = "/not-allowed"; tar.addfile(info)
        return path, {"filename": path.name, "raw_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                      "day": "2025-01-02", "inst_type": "SPOT"}

    def test_full_crc_inventory_and_prefix_distinct_from_full_parse(self):
        raw = (json.dumps(record()) + "\n").encode() * 5
        with tempfile.TemporaryDirectory() as tmp:
            path, item = self.archive(tmp, "BETH-ETH-L2orderbook-400lv-2025-01-02.data", raw)
            result = inspect_tar(path, item, member_parse_max=1)
            self.assertTrue(result["gzip_crc_verified"])
            self.assertTrue(result["tar_inventory_complete"])
            self.assertFalse(result["members"][0]["full_member_parsed"])
            self.assertFalse(result["production_replay_qualified"])
            self.assertEqual(list(Path(tmp).iterdir()), [path])

    def test_member_traversal_links_identity_and_expansion_rejected(self):
        for name, kind in [("../x", tarfile.REGTYPE), ("/x", tarfile.REGTYPE),
                           ("x", tarfile.SYMTYPE), ("BTC-USDT-L2orderbook-400lv-2025-01-02.data", tarfile.REGTYPE)]:
            with tempfile.TemporaryDirectory() as tmp:
                path, item = self.archive(tmp, name, b"x", kind)
                with self.assertRaises(QualificationError):
                    inspect_tar(path, item)
        reader = ExpandedReader(io.BytesIO(b"x" * 11), 10)
        with self.assertRaises(BudgetExceeded):
            reader.read(100)

    def test_hash_and_crc_corruption_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, item = self.archive(tmp, "BETH-ETH-L2orderbook-400lv-2025-01-02.data", (json.dumps(record())+"\n").encode())
            bad = dict(item, raw_sha256="0"*64)
            with self.assertRaises(QualificationError):
                inspect_tar(path, bad)
            corrupt = bytearray(path.read_bytes()); corrupt[-8] ^= 1; path.write_bytes(corrupt)
            item["raw_sha256"] = hashlib.sha256(corrupt).hexdigest()
            with self.assertRaises((gzip.BadGzipFile, EOFError)):
                inspect_tar(path, item)

    def test_field_error_is_quarantined_at_source_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            row = record(); row["unknown"] = "x"
            path, item = self.archive(tmp, "BETH-ETH-L2orderbook-400lv-2025-01-02.data", (json.dumps(row)+"\n").encode())
            result = inspect_tar(path, item)
            self.assertFalse(result["shape_qualified_all_members"])
            self.assertEqual(result["members"][0]["errors"][0]["physical_row_ordinal"], 0)


class TestSupplementPacket(unittest.TestCase):
    def test_consumed_or_partial_packet_cannot_reset_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            require_unused_capture(base, "run")
            (base / "run-interrupted").mkdir()
            with self.assertRaises(QualificationError):
                require_unused_capture(base, "run")

    def test_sixteen_remaining_requests_no_private_or_premium_inputs(self):
        prior = {"results": [{"name": "registry-OPTION", "instruments": [{"raw_metadata": {"instId": "ETH-USD-261106-1850-C"}}]}]}
        requests = requests_for(prior)
        self.assertEqual(len(requests), 16)
        self.assertTrue(all(r["path"].startswith("/api/v5/public/") for r in requests))
        for request in requests:
            validate_public_request(request["path"], request["params"])
        self.assertEqual([r["params"]["sz"] for r in requests if r["name"].startswith("convert-option")], ["1", "10"])
        for bad in ["ETH-USDT-SWAP", "ETH-USD-SWAP", "BTC-USD-261106-1850-C", 1]:
            with self.assertRaises(QualificationError):
                validate_public_request("/api/v5/public/convert-contract-coin", {"instId": bad, "type": "2", "sz": "1"})


if __name__ == "__main__":
    unittest.main()
