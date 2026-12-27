"""SYNTHETIC offline fixtures only. No exchange/source qualification claim."""
from __future__ import annotations

import contextlib
import copy
import csv
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import zipfile
from datetime import datetime, timezone
from decimal import Decimal

from collectors.okx.archive import BOOK_FIELDS, inspect_book_record, inspect_book_zip
from collectors.okx.catalog import (CATALOG_PATH, QualificationError, bucket_ms, decode_catalog,
                                    epoch_ms, exact_decimal, safe_download_url, validate_catalog_request)
from collectors.okx.client import (BudgetExceeded, NoRedirect, PublicMetadataClient, RequestBudget,
                                   SourceError, decode_envelope, retry_after_seconds, validate_public_request)
from collectors.okx.instruments import (IndexObservation, causal_index, in_strike_corridor,
                                        normalize_instrument, require_held_coverage)
from collectors.okx.qualification import atomic_evidence, check, health_and_headroom, main, review_identity, run, validate_packet


def catalog_request(**overrides):
    value = {"module": "4", "instType": "SPOT", "instIdList": "ETH-USDT",
             "dateAggrType": "daily", "begin": bucket_ms("2025-01-02", "4"),
             "end": bucket_ms("2025-01-02", "4")}
    value.update(overrides)
    return value


def catalog_response():
    return [{"dateAggrType": "daily", "totalSizeMB": "999", "details": [{
        "instType": "SPOT", "instId": "ETH-USDT", "groupSizeMB": "500",
        "groupDetails": [{"filename": "ETH-USDT-synthetic.zip", "dateTs": "1735776000000",
                          "sizeMB": "1.25", "url": "https://static.okx.com/synthetic.zip?token=NEVER_LOG"}]}]}]


def option_row():
    return {"instId": "ETH-USD-SYNTHETIC-C", "instType": "OPTION", "instFamily": "ETH-USD",
            "settleCcy": "ETH", "optType": "C", "stk": "2500", "ctVal": "1",
            "ctValCcy": "ETH", "ctMult": "0.1", "listTime": "1000", "expTime": "10000",
            "tickSz": "0.0001", "lotSz": "1"}


def book_record(action="snapshot", ts="1000"):
    return {"instId": "ETH-USDT", "action": action, "ts": ts,
            "asks": [["2501.00000001", "0.000001", "1"]], "bids": [["2500", "0.2", "2"]]}


class TestOkxH02Catalog(unittest.TestCase):
    def test_bucket_timezone_does_not_change_event_epoch(self):
        self.assertEqual(int(bucket_ms("2025-01-02", "4"))-int(bucket_ms("2025-01-02", "1")), 8*3600*1000)
        self.assertEqual(epoch_ms("1735776000000"), 1735776000000)

    def test_catalog_all_planned_requests_validate(self):
        packet, _ = check()
        self.assertEqual(len(packet["requests"]), 24)
        self.assertEqual({r["params"]["module"] for r in packet["requests"] if r["path"]==CATALOG_PATH}, {"1","2","3","4","11"})

    def test_catalog_rejects_pagination_depth_unknown_and_nonstring_params(self):
        for key, val in [("after", "1"), ("sz", "100"), ("depth", "100"), ("limit", "1"), ("begin", 1)]:
            with self.subTest(key=key), self.assertRaises(QualificationError):
                validate_catalog_request(catalog_request(**{key: val}))

    def test_catalog_ids_and_families_are_exclusive(self):
        for req in [catalog_request(instFamilyList="ETH-USDT"), catalog_request(instType="OPTION")]:
            with self.assertRaises(QualificationError): validate_catalog_request(req)

    def test_any_not_allowed_for_books_or_mixed_lists(self):
        for scope in ["ANY", "ANY,ETH-USDT", "ETH-USDT,ETH-USDT"]:
            with self.assertRaises(QualificationError): validate_catalog_request(catalog_request(instIdList=scope))
        validate_catalog_request(catalog_request(module="11", instIdList="ANY"))

    def test_ten_inclusive_days_and_months(self):
        validate_catalog_request(catalog_request(begin=bucket_ms("2025-01-01","4"),end=bucket_ms("2025-01-10","4")))
        with self.assertRaises(QualificationError):
            validate_catalog_request(catalog_request(begin=bucket_ms("2025-01-01","4"),end=bucket_ms("2025-01-11","4")))
        validate_catalog_request(catalog_request(dateAggrType="monthly",begin=bucket_ms("2025-01-01","4"),end=bucket_ms("2025-10-31","4")))
        with self.assertRaises(QualificationError):
            validate_catalog_request(catalog_request(dateAggrType="monthly",begin=bucket_ms("2025-01-01","4"),end=bucket_ms("2025-11-01","4")))

    def test_funding_family_monthly_and_legacy_option_constraints(self):
        r=catalog_request(module="3", instType="SWAP", instFamilyList="ETH-USDT")
        r.pop("instIdList")
        with self.assertRaises(QualificationError): validate_catalog_request(r)
        validate_catalog_request({**r,"dateAggrType":"monthly"})
        with self.assertRaises(QualificationError): validate_catalog_request(catalog_request(module="6",dateAggrType="monthly"))
        with self.assertRaises(QualificationError):
            validate_catalog_request({**r,"module":"6","instType":"OPTION","instFamilyList":"ETH-USD,BTC-USD"})

    def test_catalog_aliases_and_size_only_count_unique_children(self):
        d=catalog_response(); child=d[0]["details"][0]["groupDetails"][0]
        d[0]["details"][0]["groupDetails"].append(copy.deepcopy(child))
        out=decode_catalog(d,catalog_request())
        self.assertEqual(out["estimated_unique_file_mb"],"1.25")
        self.assertEqual(len(out["files"]),1)
        self.assertNotIn("NEVER_LOG",json.dumps(out))
        self.assertIsNone(out["files"][0]["content_sha256"])
        child["dataTs"]=child["dateTs"]
        d[0]["details"][0]["groupDetails"]=[child]
        decode_catalog(d,catalog_request())
        child["dataTs"]="1"
        with self.assertRaises(QualificationError): decode_catalog(d,catalog_request())

    def test_empty_catalog_not_complete_no_listing_or_confirmed_no_data(self):
        for data in ([],[{"dateAggrType":"daily","details":[]}]):
            result=decode_catalog(data,catalog_request())
            self.assertFalse(result["complete_history_verified"])
            self.assertEqual(result["status"],"NO_FILES_RETURNED_REASON_UNRESOLVED")

    def test_observed_borrow_aggregate_is_not_a_fake_spot_symbol(self):
        data=catalog_response();group=data[0]["details"][0]
        group.update(instId="",instFamily="",ccy="")
        result=decode_catalog(data,catalog_request(module="11",instIdList="ANY"))
        self.assertEqual(result["files"][0]["scope"],"ALL_MARGIN_CURRENCIES")
        with self.assertRaises(QualificationError):decode_catalog(data,catalog_request())

    def test_catalog_wrong_scope_unknown_shape_quarantine(self):
        for field,value in [("instId","BTC-USDT"),("instType","OPTION"),("groupDetails",{})]:
            data=catalog_response();data[0]["details"][0][field]=value
            with self.assertRaises(QualificationError): decode_catalog(data,catalog_request())

    def test_urls_require_exact_https_origin_no_credentials(self):
        for url in ["http://static.okx.com/a","https://static.okx.com.evil/a","https://user:secret@static.okx.com/a",
                    "https://127.0.0.1/a","file:///etc/passwd","https://static.okx.com:8443/a","https://static.okx.com/a#token"]:
            with self.subTest(url=url), self.assertRaises(QualificationError): safe_download_url(url)

    def test_signed_url_change_does_not_change_file_identity(self):
        a=catalog_response();b=copy.deepcopy(a);b[0]["details"][0]["groupDetails"][0]["url"]="https://static.okx.com/synthetic.zip?token=DIFFERENT"
        self.assertEqual(decode_catalog(a,catalog_request()),decode_catalog(b,catalog_request()))


class TestOkxH02Client(unittest.TestCase):
    def test_business_errors_not_success_or_empty(self):
        with self.assertRaises(SourceError) as cm: decode_envelope(b'{"code":"51000","data":[]}')
        self.assertFalse(cm.exception.retryable)
        self.assertEqual(decode_envelope(b'{"code":"0","data":[]}'),[])

    def test_json_duplicate_keys_nonfinite_and_shape_rejected(self):
        for raw in [b'{"code":"0","code":"1","data":[]}',b'{"code":"0","data":[NaN]}',b'[]',b'{"code":0,"data":[]}',b'{"code":"0","data":{}}',b'<html>no</html>']:
            with self.subTest(raw=raw),self.assertRaises(SourceError): decode_envelope(raw)

    def test_private_unknown_routes_and_wrong_reference_role_blocked(self):
        for path in ["/api/v5/account/balance","/api/v5/trade/order","https://evil/api"]:
            with self.assertRaises(QualificationError): validate_public_request(path,{})
        with self.assertRaises(QualificationError): validate_public_request("/api/v5/public/instruments",{"instType":"OPTION"})
        with self.assertRaises(QualificationError): validate_public_request("/api/v5/market/history-index-candles",{"instId":"ETH-USDT","bar":"1m","after":"1","limit":"100"})

    def test_retry_after_seconds_and_http_date(self):
        self.assertEqual(retry_after_seconds("5"),5)
        self.assertEqual(retry_after_seconds("Thu, 05 Nov 2026 12:00:10 GMT",datetime(2026,11,5,12,0,tzinfo=timezone.utc)),10)
        self.assertEqual(retry_after_seconds("bad"),0)
        with self.assertRaises(SourceError): retry_after_seconds("inf")

    def test_redirects_are_never_followed(self):
        self.assertIsNone(NoRedirect().redirect_request(None,None,302,"",{},"https://evil/"))

    def test_attempt_budget_and_minimum_interval_include_retries(self):
        now=[0.0];events=[];calls=[]
        def transport(url,timeout,cap):
            calls.append(now[0])
            if len(calls)==1: raise SourceError("HTTP_429",retryable=True,retry_after=2)
            return b'{"code":"0","data":[]}',{"http_status":200}
        def sleep(n): now[0]+=n
        c=PublicMetadataClient(budget=RequestBudget(attempts_max=2),transport=transport,clock=lambda:now[0],sleep=sleep,recorder=lambda e,r:events.append(e))
        c.get(CATALOG_PATH,catalog_request())
        self.assertEqual(c.budget.attempts,2);self.assertGreaterEqual(calls[1]-calls[0],2)
        self.assertEqual(events[0]["status"],"ERROR")
        with self.assertRaises(BudgetExceeded):c.get(CATALOG_PATH,catalog_request())

    def test_oversized_body_and_aggregate_body_bound(self):
        raw=b'{"code":"0","data":[]}'
        c=PublicMetadataClient(budget=RequestBudget(response_bytes_max=3),transport=lambda *a:(raw,{}))
        with self.assertRaises(BudgetExceeded):c.get(CATALOG_PATH,catalog_request())
        c=PublicMetadataClient(budget=RequestBudget(total_bytes_max=len(raw)),transport=lambda *a:(raw,{}))
        c.get(CATALOG_PATH,catalog_request())
        with self.assertRaises(BudgetExceeded):c.get(CATALOG_PATH,catalog_request())

    def test_no_early_retry_when_retry_after_exceeds_cap(self):
        c=PublicMetadataClient(transport=lambda *a:(_ for _ in ()).throw(SourceError("HTTP_429",retryable=True,retry_after=31)))
        with self.assertRaises(BudgetExceeded):c.get(CATALOG_PATH,catalog_request())
        self.assertEqual(c.budget.attempts,1)


class TestOkxH02Instruments(unittest.TestCase):
    def test_native_contract_factors_preserved_without_invented_conversion(self):
        row=option_row();out=normalize_instrument(row,observed_at_ms=2000)
        self.assertEqual(out["raw_metadata"]["ctVal"],"1");self.assertEqual(out["raw_metadata"]["ctMult"],"0.1")
        self.assertEqual(out["quantity_unit"],"CONTRACTS");self.assertIn("UNQUALIFIED",out["conversion_status"])
        self.assertIn("NOT_EXPIRED_UNIVERSE",out["historical_universe_status"])
        self.assertNotIn("effective_base_per_contract",out)

    def test_wrong_family_settlement_and_numeric_precision_fail_closed(self):
        for field,value in [("instFamily","ETH-USD_UM"),("settleCcy","USD"),("optType","X"),("ctVal","0"),("stk",2500.0)]:
            row=option_row();row[field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):normalize_instrument(row,observed_at_ms=2000)
        with self.assertRaises(QualificationError):exact_decimal("1e999999")

    def test_revision_changes_without_rekeying_identity_and_no_backdating(self):
        row=option_row();a=normalize_instrument(row,observed_at_ms=2000);row["tickSz"]="0.0002";b=normalize_instrument(row,observed_at_ms=3000)
        self.assertEqual(a["instrument_key"],b["instrument_key"]);self.assertNotEqual(a["instrument_revision"],b["instrument_revision"])
        self.assertEqual(a["observed_at_ms"],2000);self.assertIn("NOT_BACKDATED",a["historical_known_time_status"])

    def test_spot_units_and_beth_not_triangular_or_btc(self):
        out=normalize_instrument({"instType":"SPOT","instId":"BETH-ETH","baseCcy":"BETH","quoteCcy":"ETH"},observed_at_ms=1)
        self.assertEqual(out["quantity_unit"],"BASE_COIN")
        for ident in ["BETH-USDT","BTC-USDT"]:
            with self.assertRaises(QualificationError):normalize_instrument({"instType":"SPOT","instId":ident},observed_at_ms=1)

    def test_corridor_is_exact_inclusive_and_uses_historical_index(self):
        for k,expected in [("2000",True),("3000",True),("1999.99999999999999999999999999999999",False),("3000.00000000000000000000000000000001",False)]:
            self.assertEqual(in_strike_corridor(k,"2500"),expected)
        self.assertTrue(in_strike_corridor("2100","2500"));self.assertFalse(in_strike_corridor("2100","3000"))

    def test_missing_stale_future_wrong_index_or_premium_block_selection(self):
        samples=[[],[IndexObservation("ETH-USD",Decimal(2500),1,1)],
                 [IndexObservation("ETH-USD",Decimal(2500),1001,1001)],
                 [IndexObservation("ETH-USDT",Decimal(2500),900,901)],
                 [IndexObservation("ETH-USD",Decimal(1),900,901,role="OPTION_PREMIUM")]]
        for sample in samples:
            with self.assertRaises(QualificationError):causal_index(sample,at_ms=1000,max_age_ms=100)

    def test_reference_same_time_order_and_conflict_are_explicit(self):
        ref=IndexObservation("ETH-USD",Decimal(2500),1000,1000,2)
        with self.assertRaises(QualificationError):causal_index([ref],at_ms=1000,max_age_ms=100)
        with self.assertRaises(QualificationError):causal_index([ref],at_ms=1000,at_order=1,max_age_ms=100)
        self.assertEqual(causal_index([ref],at_ms=1000,at_order=2,max_age_ms=100),ref)
        with self.assertRaises(QualificationError):causal_index([ref,IndexObservation("ETH-USD",Decimal(2501),1000,1000,2)],at_ms=1000,at_order=2,max_age_ms=100)

    def test_held_outside_corridor_cannot_force_close_or_use_raw_as_accepted(self):
        with self.assertRaises(QualificationError):require_held_coverage(inside_corridor=False,accepted_extended_coverage=False)
        require_held_coverage(inside_corridor=False,accepted_extended_coverage=True)


class TestOkxH02Archive(unittest.TestCase):
    def inspect(self, rows, *, name="fixture.jsonl", **limits):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"fixture.zip"
            with zipfile.ZipFile(p,"w") as z:z.writestr(name,"\n".join(json.dumps(r) for r in rows))
            return inspect_book_zip(p,expected_ids={"ETH-USDT"},**limits)

    def test_jsonl_snapshot_updates_same_time_are_shape_only_not_replay(self):
        out=self.inspect([book_record(),book_record("update"),book_record("snapshot","999")])
        self.assertEqual(out["records"],3);self.assertEqual(out["same_timestamp_adjacent_records"],1)
        self.assertEqual(out["timestamp_decreases"],1);self.assertFalse(out["replay_qualified"])
        self.assertEqual(out["quantity_mutation_and_zero_rule"],"UNQUALIFIED")

    def test_csv_quoting_bom_and_fractional_quantities(self):
        row=book_record();s=io.StringIO();writer=csv.DictWriter(s,fieldnames=sorted(BOOK_FIELDS));writer.writeheader()
        writer.writerow({k:json.dumps(v) if isinstance(v,list) else v for k,v in row.items()})
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"f.zip"
            with zipfile.ZipFile(p,"w") as z:z.writestr("f.csv",("\ufeff"+s.getvalue()).encode())
            self.assertEqual(inspect_book_zip(p,expected_ids={"ETH-USDT"})["records"],1)

    def test_zero_and_empty_arrays_do_not_prove_delete_or_heartbeat_rule(self):
        r=book_record("update");r["bids"]=[];r["asks"][0][1]="0"
        out=self.inspect([r]);self.assertFalse(out["bootstrap_allowed"])

    def test_unknown_header_layout_side_count_and_negative_quantity_rejected(self):
        cases=[];r=book_record();r["seqId"]=1;cases.append(r)
        r=book_record();r["asks"][0].append("0");cases.append(r)
        r=book_record();r["asks"][0][1]="-1";cases.append(r)
        for r in cases:
            with self.assertRaises(QualificationError):inspect_book_record(r,{"ETH-USDT"})

    def test_unsafe_members_duplicates_zip_bombs_and_record_caps(self):
        for name in ["../escape.jsonl","/abs.jsonl","a\\escape.jsonl","unknown.bin"]:
            with self.subTest(name=name),self.assertRaises(QualificationError):self.inspect([book_record()],name=name)
        with self.assertRaises(QualificationError):self.inspect([book_record(),book_record()],max_records=1)
        with self.assertRaises(QualificationError):self.inspect([book_record()],max_line_bytes=8)
        with self.assertRaises(QualificationError):self.inspect([book_record()],max_expanded=8)

    def test_symlink_encrypted_duplicates_and_empty_files_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"f.zip";info=zipfile.ZipInfo("f.jsonl");info.external_attr=(stat.S_IFLNK|0o777)<<16
            with zipfile.ZipFile(p,"w") as z:z.writestr(info,"target")
            with self.assertRaises(QualificationError):inspect_book_zip(p,expected_ids={"ETH-USDT"})
        with self.assertRaises(QualificationError):self.inspect([])


class TestOkxH02Gate(unittest.TestCase):
    def test_check_has_no_runtime_or_network_side_effects(self):
        with patch("socket.socket",side_effect=AssertionError("network forbidden")),patch("os.mkdir",side_effect=AssertionError("runtime writes forbidden")),contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["check"]),0)
        self.assertEqual(json.loads(out.getvalue())["planned_requests"],24)

    def test_run_missing_approval_or_wrong_hash_blocks_before_io(self):
        packet,identity=check()
        with patch.dict(os.environ,{},clear=True),patch("collectors.okx.qualification.health_and_headroom",side_effect=AssertionError("gate bypass")):
            with self.assertRaises(QualificationError):run(packet,identity)
        with patch.dict(os.environ,{"PRIMUS_HMD_OKX_H02_METADATA_APPROVED":"approved","PRIMUS_HMD_OKX_H02_REVIEW_SHA256":"wrong"},clear=True):
            with self.assertRaises(QualificationError):run(packet,identity)

    def test_packet_rejects_new_scopes_budgets_or_writers(self):
        packet,_=check()
        for key,value in [("archive_downloads_allowed",True),("runtime_root","/tmp/elsewhere"),("base_url","https://evil")]:
            p=copy.deepcopy(packet);p[key]=value
            with self.assertRaises(QualificationError):validate_packet(p)
        p=copy.deepcopy(packet);p["limits"]["http_attempts"]=41
        with self.assertRaises(QualificationError):validate_packet(p)
        p=copy.deepcopy(packet);p["requests"][6]["params"]["begin"]=bucket_ms("2024-01-01","4")
        with self.assertRaises(QualificationError):validate_packet(p)

    def test_source_fingerprint_and_private_immutable_evidence(self):
        self.assertEqual(len(review_identity()["review_sha256"]),64)
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"private"/"evidence.json";atomic_evidence(p,b'{}');atomic_evidence(p,b'{}')
            self.assertEqual(stat.S_IMODE(p.stat().st_mode),0o640)
            self.assertEqual(stat.S_IMODE(p.parent.stat().st_mode),0o750)
            with self.assertRaises(QualificationError):atomic_evidence(p,b'{"changed":true}')

    def test_monitor_stale_and_new_failure_block_but_declared_exception_is_not_hidden(self):
        packet,_=check()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p=root/"state/monitoring/discord_monitor.json";p.parent.mkdir(parents=True)
            state={"status":"pass","updated_at":datetime.now(timezone.utc).isoformat(),
                   "operational_status":"blocked","blocked_checks":["expected_heartbeats"]}
            # Test fixtures only, never production monitor state.
            def save(): p.write_text(json.dumps(state))
            save()
            with patch("collectors.okx.qualification.RUNTIME",root),patch("os.statvfs",return_value=SimpleNamespace(f_bavail=200*1024**3,f_frsize=1,f_favail=1_000_000)):
                self.assertEqual(health_and_headroom(packet)["declared_existing_exceptions"],["expected_heartbeats"])
                state["blocked_checks"].append("new_failure");save()
                with self.assertRaises(QualificationError):health_and_headroom(packet)
                state["blocked_checks"]=[];state["updated_at"]="2000-01-01T00:00:00Z";save()
                with self.assertRaises(QualificationError):health_and_headroom(packet)

    def offline_run(self, tmp, attempt_cap=40):
        packet,identity=check();now=[0.0]
        def factory(**kwargs):
            return PublicMetadataClient(budget=RequestBudget(attempts_max=attempt_cap),
                transport=lambda *args:(b'{"code":"0","data":[]}',{"http_status":200}),
                clock=lambda:now[0],sleep=lambda n:now.__setitem__(0,now[0]+n),recorder=kwargs["recorder"])
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ,{"PRIMUS_HMD_OKX_H02_METADATA_APPROVED":"approved",
                                                       "PRIMUS_HMD_OKX_H02_REVIEW_SHA256":identity["review_sha256"]},clear=True))
            for target,value in [("RUNTIME",Path(tmp)),("health_and_headroom",lambda p:{}),
                                 ("PublicMetadataClient",factory)]:
                stack.enter_context(patch("collectors.okx.qualification."+target,value))
            for target in ["resource.setrlimit","os.sched_setaffinity","signal.signal","signal.alarm"]:
                stack.enter_context(patch("collectors.okx.qualification."+target))
            stack.enter_context(patch("socket.socket",side_effect=AssertionError("network forbidden")))
            result=run(packet,identity)
        return result,json.loads(Path(result["evidence"]).read_text())

    def test_full_metadata_runner_offline_preserves_unresolved_empty_states(self):
        with tempfile.TemporaryDirectory() as tmp:
            result,report=self.offline_run(tmp)
            self.assertEqual(result["completed_requests"],24)
            self.assertEqual(report["http_attempts"],24)
            self.assertFalse(report["source_qualified"])
            self.assertEqual(report["not_attempted_requests"],[])
            self.assertIn("UNRESOLVED",report["results"][0]["status"])
            run_dir=Path(result["evidence"]).parent
            self.assertEqual(len(list(run_dir.glob("attempt-*.json"))),24)
            self.assertEqual(len(list((run_dir/"responses").glob("*.json"))),1)
            self.assertFalse((Path(tmp)/"storage").exists())

    def test_runner_budget_stop_retains_completed_work_and_explicit_remaining_requests(self):
        with tempfile.TemporaryDirectory() as tmp:
            result,report=self.offline_run(tmp,attempt_cap=2)
            self.assertEqual(result["status"],"INCOMPLETE_OR_QUARANTINED")
            self.assertEqual(report["http_attempts"],2)
            self.assertEqual(len(report["not_attempted_requests"]),22)
            self.assertIn("cap",report["terminal_stop"])


if __name__ == "__main__":
    unittest.main()
