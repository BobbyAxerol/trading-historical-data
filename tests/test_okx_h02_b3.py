"""Supplementary H02 tests; generated catalog bodies are synthetic."""
from copy import deepcopy
from datetime import datetime, timezone
from email.message import Message
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, Mock
from urllib.error import HTTPError

from collectors.okx import b3
from collectors.okx.catalog import bucket_ms, decode_catalog, QualificationError
from collectors.okx.client import PublicMetadataClient, RequestBudget, SourceError, public_get


def generated_data(request):
    p = request["params"]
    day = datetime.fromtimestamp(int(p["begin"])/1000, timezone.utc).date().isoformat()
    groups = []
    for scope in p.get("instIdList", p.get("instFamilyList")).split(","):
        prefix = scope
        if p["instType"] == "SWAP": prefix += "-SWAP"
        if p["instType"] == "FUTURES": prefix += "-futureschain"
        if p["instType"] == "OPTION": prefix += "-optionchain"
        name = prefix + "-L2orderbook-400lv-" + day + ".tar.gz"
        groups.append({"instType": p["instType"], "instId" if p["instType"] == "SPOT" else "instFamily": scope,
                       "groupDetails": [{"dateTs": p["begin"], "filename": name, "sizeMB": "1.25",
                                         "url": "https://static.okx.com/" + name}]})
    return [{"dateAggrType": "daily", "details": groups}]


class TestB3Inventory(unittest.TestCase):
    def setUp(self):
        self.packet = json.loads(b3.PACKET.read_bytes())
        self.requests = b3.requests_for(self.packet)

    def test_exact_horizon_276_requests_grouped_canaries_and_no_monthly(self):
        self.assertEqual(len(self.requests), 276)
        self.assertEqual(sum(x["canary"] for x in self.requests), 4)
        self.assertTrue(all(x["params"]["dateAggrType"] == "daily" for x in self.requests))
        self.assertEqual(min(int(x["params"]["begin"]) for x in self.requests), int(bucket_ms("2025-01-01", "4")))
        self.assertEqual(max(int(x["params"]["end"]) for x in self.requests), int(bucket_ms("2026-11-04", "4")))
        self.assertTrue(all((int(x["params"]["end"])-int(x["params"]["begin"]))//86_400_000 < 10 for x in self.requests))

    def test_grouped_canary_must_prove_both_scopes(self):
        request = self.requests[0]
        data = generated_data(request)
        decoded = decode_catalog(data, request["params"])
        b3.validate_inventory_result(decoded, request)
        decoded["files"].pop()
        with self.assertRaises(QualificationError): b3.validate_inventory_result(decoded, request)

    def test_bucket_and_filename_mismatch_rejected(self):
        request = self.requests[0]
        for bad in ["bucket", "filename"]:
            decoded = decode_catalog(generated_data(request), request["params"])
            if bad == "bucket": decoded["files"][0]["bucket_ms"] += 86_400_000 * 10
            else: decoded["files"][0]["filename"] = "other.tar.gz"
            with self.assertRaises(QualificationError): b3.validate_inventory_result(decoded, request)

    def test_query_completion_is_not_acquisition_or_source_coverage(self):
        results = [{"request": r, **decode_catalog(generated_data(r), r["params"])} for r in self.requests]
        summary = b3.inventory_summary(self.packet, results)
        self.assertTrue(summary["all_daily_windows_queried"])
        self.assertFalse(summary["source_qualified"])
        self.assertEqual(len(summary["scopes"]), 6)
        self.assertTrue(all(s["unlisted_days_reason_unresolved"] for s in summary["scopes"]))

    def test_repeated_locator_not_double_counted_and_revision_retained(self):
        request = self.requests[0]
        result = {"request": request, **decode_catalog(generated_data(request), request["params"])}
        self.assertEqual(b3.inventory_summary(self.packet, [result,result])["unique_files"], 2)
        revised = deepcopy(result); revised["files"][0]["estimated_size_mb"] = "2.0"
        self.assertEqual(len(b3.inventory_summary(self.packet,[result,revised])["revisions"]), 1)

    def test_wrong_approval_or_hash_blocks_before_runtime_health_or_network(self):
        with patch.object(b3, "validate_packet"), patch.object(b3, "health_and_headroom") as health, patch.dict("os.environ", {}, clear=True):
            with self.assertRaises(QualificationError): b3.run("metadata")
            health.assert_not_called()
        with patch.object(b3, "validate_packet"), patch.object(b3, "health_and_headroom") as health, patch.dict("os.environ", {"PRIMUS_HMD_OKX_H02_B3_APPROVED":"approved", "PRIMUS_HMD_OKX_H02_B3_REVIEW_SHA256":"wrong"}, clear=True):
            with self.assertRaises(QualificationError): b3.run("metadata")
            health.assert_not_called()

    def test_failed_canary_stops_immediately_and_persists_request_plan(self):
        class Client:
            budget = RequestBudget()
            def __init__(self, **kw): pass
            def get(self, path, params):
                self.budget.attempts += 1
                raise SourceError("HTTP_400")
        with tempfile.TemporaryDirectory() as tmp, patch.object(b3,"PublicMetadataClient",Client), patch.object(b3,"health_and_headroom"), patch.object(b3,"process_limits"):
            folder = Path(tmp)
            report = b3.metadata(self.packet, folder, {})
            self.assertEqual(report["http_attempts"],1)
            self.assertEqual(report["completed_requests"],0)
            self.assertEqual(report["status"],"INCOMPLETE")
            self.assertEqual(len(json.loads((folder/"requests.json").read_bytes())),276)
            self.assertFalse(report["inventory"]["all_daily_windows_queried"])


class TestHTTPFailureEvidence(unittest.TestCase):
    def test_transport_keeps_bounded_http_error_body(self):
        headers = Message(); headers["Content-Type"] = "application/json"
        body = b'{"code":"51000","msg":"fixture bad parameter","data":[]}'
        exc = HTTPError("https://openapi.okx.com/test",400,"bad request",headers,io.BytesIO(body))
        opener = Mock(); opener.open.side_effect = exc
        with patch("collectors.okx.client.build_opener",return_value=opener):
            raw,meta = public_get("https://openapi.okx.com/test",1,1024)
        self.assertEqual(raw,body); self.assertEqual(meta["http_status"],400)

    def test_http_failure_even_code_zero_counts_and_records_body(self):
        saved=[]
        body=b'{"code":"0","data":[]}'
        client=PublicMetadataClient(transport=lambda *a:(body,{"http_status":400}),recorder=lambda event,raw:saved.append((event,raw)))
        with self.assertRaises(SourceError):
            client.get(b3.CATALOG_PATH,b3.requests_for({"start_day":"2025-01-01","end_day_inclusive":"2026-11-04"})[0]["params"])
        self.assertEqual(client.budget.received_bytes,len(body))
        self.assertEqual(saved[0][0]["error_code"],"HTTP_400")
        self.assertEqual(saved[0][1],body)


if __name__=="__main__": unittest.main()
