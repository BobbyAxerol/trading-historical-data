"""Offline H01 design-freeze assertions, not an OKX decoder or source test."""

from __future__ import annotations

import json
import unittest
from decimal import Decimal
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / "configs" / "okx_historical_v1.contract.json"


class TestOkxH01Contracts(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.contract = json.loads(CONTRACT.read_text(encoding="utf-8"))

    def test_design_freeze_is_not_an_executable_job_or_release(self) -> None:
        for key in ("executable", "runtime_enabled", "network_enabled", "release_enabled"):
            self.assertIs(self.contract[key], False, key)
        self.assertEqual(self.contract["status"], "H01_DESIGN_FREEZE_NOT_DEPLOYED")

    def test_roots_are_the_existing_dedicated_runtime_only(self) -> None:
        roots = self.contract["roots"]
        base = "/srv/primus/historical-market-data"
        self.assertEqual(roots["runtime"], base)
        for key in ("storage", "state", "logs", "releases"):
            self.assertEqual(roots[key], f"{base}/{key}")

    def test_initial_fixed_symbols_and_exact_contract_families(self) -> None:
        scope = self.contract["book_scope"]
        fixed = {(item["inst_type"], item["inst_id"]) for item in scope["fixed_instruments"]}
        self.assertEqual(fixed, {("SPOT", "ETH-USDT"), ("SPOT", "BETH-ETH"),
                                ("SWAP", "ETH-USDT-SWAP"), ("SWAP", "ETH-USD-SWAP")})
        families = {(item["inst_type"], item["inst_family"], item["settle_ccy"])
                    for item in scope["contract_families"]}
        self.assertEqual(families, {("FUTURES", "ETH-USD", "ETH"), ("OPTION", "ETH-USD", "ETH")})
        self.assertTrue(all(x["actual_dated_ids_required"] for x in scope["contract_families"]))
        self.assertTrue(scope["expired_universe_required"])
        self.assertEqual(scope["beth_strategy_assumption"], "NONE")

    def test_book_bounds_and_other_dataset_history_are_not_conflated(self) -> None:
        scope = self.contract["book_scope"]
        self.assertEqual(scope["start_inclusive_utc"], "2025-01-01T00:00:00Z")
        self.assertEqual(scope["end_exclusive_policy"], "LAST_VERIFIED_PUBLISHED_ARCHIVE_BOUNDARY")
        self.assertFalse(scope["live_continuation_enabled"])
        self.assertIn("BETH-USDT", scope["excluded"])
        self.assertIn("BTC_BOOKS", scope["excluded"])
        self.assertIn("PRE_2025_PUBLISHED_BOOKS", scope["excluded"])
        self.assertEqual(self.contract["non_book_scope"], "FULLEST_QUALIFIED_SOURCE_HISTORY_UNDER_SEPARATE_PHASE_GATES")

    def test_option_reference_rights_and_no_unapproved_expiry_pruning(self) -> None:
        option = self.contract["option_selection"]
        self.assertEqual(option["reference_instrument"], "ETH-USD")
        self.assertEqual(option["reference_role"], "OKX_INDEX")
        self.assertEqual(option["strike_ccy"], "USD")
        self.assertEqual(option["rights"], ["C", "P"])
        self.assertIsNone(option["dte_cap"])
        self.assertIsNone(option["expiry_count_cap"])
        self.assertTrue(option["asof_reference_required"])
        self.assertEqual(option["missing_reference_policy"], "BLOCK_AFFECTED_SELECTION")

    def test_exact_decimal_inclusive_corridor_specification_examples(self) -> None:
        option = self.contract["option_selection"]
        self.assertEqual(option["lower_multiplier"], "0.80")
        self.assertEqual(option["upper_multiplier"], "1.20")
        self.assertTrue(option["inclusive"])
        for spot, strike, expected in [
            ("2500", "2000", True), ("2500", "3000", True),
            ("2500", "1999.999999", False), ("2500", "3000.000001", False),
            ("3000", "2400", True), ("3000", "3600", True),
            ("2500", "2100", True), ("3000", "2100", False),
        ]:
            with self.subTest(spot=spot, strike=strike):
                eligible = (Decimal(option["lower_multiplier"]) * Decimal(spot)
                            <= Decimal(strike)
                            <= Decimal(option["upper_multiplier"]) * Decimal(spot))
                self.assertEqual(eligible, expected)

    def test_bootstrap_and_held_coverage_cannot_synthesize_quotes(self) -> None:
        option = self.contract["option_selection"]
        self.assertEqual(option["entry_bootstrap"], "QUALIFIED_PAST_SNAPSHOT_PLUS_REQUIRED_UPDATES")
        self.assertEqual(option["holding_coverage"], "PREFLIGHT_EXTENDED_COVERAGE_OR_BLOCK_AFFECTED_RUN")
        self.assertEqual(option["on_corridor_exit"], "NO_FORCED_CLOSE_OR_SYNTHETIC_QUOTE")

    def test_sparse_depth_exact_cursor_and_read_only_consumer(self) -> None:
        book = self.contract["book_contract"]
        self.assertEqual(book["served_depth_per_side"], 100)
        self.assertEqual(book["query_interval"], "START_INCLUSIVE_END_EXCLUSIVE")
        self.assertIn("NO_INVENTED_LIQUIDITY", book["thin_book_policy"])
        self.assertIn("file_content_hash", book["cursor_identity"])
        self.assertIn("message_ordinal", book["cursor_identity"])
        for key in ("timestamp_only_cursor_allowed", "offset_pagination_allowed",
                    "checkpoint_can_heal_gap", "consumer_network_io_allowed", "consumer_canonical_write_allowed"):
            self.assertFalse(book[key], key)
        self.assertTrue(book["immutable_file_manifest_required"])

    def test_contract_units_and_effective_revisions_are_not_guessed(self) -> None:
        units = self.contract["identity_and_units"]
        self.assertEqual(units["instrument_identity"],
                         ["venue", "entity_profile", "inst_type", "provider_inst_id"])
        self.assertTrue(units["instrument_revision_required"])
        self.assertTrue(units["raw_contract_factors_preserved"])
        self.assertEqual(units["unqualified_scale_policy"],
                         "BLOCK_NATIVE_TO_NOTIONAL_CONVERSION_NOT_DEFAULT_ONE")
        for key in ("blanket_contract_multiplier_allowed",
                    "usd_usdt_or_premium_strike_equivalence_allowed"):
            self.assertFalse(units[key], key)
        self.assertTrue({"premium_ccy", "settlement_ccy", "strike_ccy", "ctVal",
                         "ctValCcy", "ctMult", "valid_from", "known_from"}
                        .issubset(units["dimension_required_fields"]))

    def test_source_order_and_historical_known_time_are_explicit(self) -> None:
        book = self.contract["book_contract"]
        self.assertEqual(book["time_basis"], "UTC_EPOCH_MILLISECONDS_SOURCE_PRECISION_PRESERVED")
        self.assertIn("NOT_TIMESTAMP_ONLY", book["event_identity"])
        self.assertIn("NO_FABRICATED_RECEIVE_TIME", book["known_time_policy"])
        self.assertTrue({"source_content_hash", "decoder_profile_version",
                         "selection_policy_version", "known_time_basis", "quality_flags"}
                        .issubset(book["provenance_required"]))

    def test_raw_and_legacy_contracts_are_preserved(self) -> None:
        storage = self.contract["storage_contract"]
        self.assertEqual(storage["legacy_loader_contract"], "hmd-loader-v1")
        self.assertEqual(storage["new_okx_reader_status"], "PROPOSED_NOT_RELEASED")
        for key in ("raw_prune_enabled", "raw_size_reduced_by_strike_filter_guaranteed",
                    "legacy_timezone_or_signature_change_allowed", "frozen_deribit_v1_mutation_allowed"):
            self.assertFalse(storage[key], key)

    def test_resource_candidates_are_not_accepted_or_reserved_capacity(self) -> None:
        resources = self.contract["resource_candidates"]
        self.assertEqual(resources["status"], "REQUIRES_H03_ACCEPTANCE_NOT_RESERVED")
        self.assertEqual(resources["heavy_jobs"], 1)
        self.assertEqual(resources["batch_target_mib"], 8)
        self.assertEqual(resources["batch_output_ceiling_mib"], 32)
        self.assertEqual(resources["prefetch_default"], 0)
        self.assertLessEqual(resources["prefetch_max"], 1)
        self.assertTrue(resources["host_growth_allowance_required"])

    def test_expansion_never_auto_starts_or_changes_canonical_authority(self) -> None:
        expansion = self.contract["expansion"]
        for key in ("H09A", "H09B", "H09C"):
            self.assertFalse(expansion[key]["enabled"])
        for key in ("H09B", "H09C"):
            self.assertEqual(expansion[key]["approval"], "DEFERRED_OWNER_REQUEST_ONLY")
        self.assertTrue(expansion["same_identity_schema_and_reader"])
        self.assertTrue(expansion["additive_immutable_manifest"])
        self.assertFalse(expansion["automatic_expansion_allowed"])


if __name__ == "__main__":
    unittest.main()
