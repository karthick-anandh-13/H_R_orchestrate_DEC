import csv
import importlib.util
import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
ENGINE_PATH = ROOT / "code" / "main.py"
SPEC = importlib.util.spec_from_file_location(
    "campaign_engine",
    ENGINE_PATH,
)
engine = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(engine)


def candidate(
    ad_id,
    scope_id,
    cost,
    *,
    scope_cap,
    ad_cap=None,
    outcomes=10,
    spend=50,
    remaining_capacity=None,
    secondary_status="confirmed",
    secondary_pass=True,
    primary_status="confirmed",
):
    return {
        "ad_id": ad_id,
        "scope_id": scope_id,
        "scope": {
            "scope_id": scope_id,
            "max_spend_usd": scope_cap,
        },
        "ad_limit": (
            {
                "max_spend_usd": ad_cap,
                "remaining_capacity": remaining_capacity,
            }
            if ad_cap is not None or remaining_capacity is not None
            else None
        ),
        "primary_status": primary_status,
        "outcomes": outcomes,
        "secondary_status": secondary_status,
        "secondary_pass": secondary_pass,
        "spend": spend,
        "cost": cost,
    }


class ContributionTests(unittest.TestCase):
    def test_missing_incentive_cost_means_zero(self):
        request = {
            "question": "",
            "outcome_value_usd": "26",
            "incentive_cost_usd": "",
        }
        self.assertEqual(engine.contribution(request, "ad_01"), 26)

    def test_signed_contribution_is_ad_specific_and_deducts_incentive(self):
        request = {
            "question": (
                "The terms are $22 per qualifying unit for ad_09 "
                "and $25 per qualifying unit for ad_11."
            ),
            "incentive_cost_usd": "0.55",
        }
        self.assertEqual(engine.contribution(request, "ad_09"), 21.45)
        self.assertEqual(engine.contribution(request, "ad_11"), 24.45)
        self.assertIsNone(engine.contribution(request, "ad_12"))


class LimitAndAllocationTests(unittest.TestCase):
    def test_limit_must_be_effective_and_reported_by_cutoff(self):
        data = {
            "limits_by_pair": {
                ("scope_1", "ad_1"): [
                    {
                        "limit_id": "old",
                        "effective_on": "2026-01-01",
                        "reported_on": "2026-01-01",
                    },
                    {
                        "limit_id": "not_yet_effective",
                        "effective_on": "2026-04-01",
                        "reported_on": "2026-02-01",
                    },
                    {
                        "limit_id": "reported_late",
                        "effective_on": "2026-01-15",
                        "reported_on": "2026-03-15",
                    },
                    {
                        "limit_id": "current",
                        "effective_on": "2026-02-01",
                        "reported_on": "2026-02-02",
                    },
                ]
            }
        }

        selected = engine.applicable_ad_limit(
            "scope_1",
            "ad_1",
            "2026-03-01",
            data,
        )
        self.assertEqual(selected["limit_id"], "current")

    def test_multiple_ads_share_scope_aggregate_cap(self):
        request = {
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
        }
        items = [
            candidate("ad_01", "scope_1", 5, scope_cap=70, ad_cap=30),
            candidate("ad_02", "scope_1", 6, scope_cap=70, ad_cap=50),
        ]

        allocations, unallocated = engine.alloc(request, items)

        self.assertEqual(
            [
                (item["ad_variant_id"], item["allocation_usd"])
                for item in allocations
            ],
            [("ad_01", 30.0), ("ad_02", 40.0)],
        )
        self.assertEqual(unallocated, 30)

    def test_same_ad_can_be_funded_in_multiple_scopes(self):
        request = {
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
        }
        items = [
            candidate("ad_01", "scope_1", 5, scope_cap=30),
            candidate("ad_01", "scope_2", 6, scope_cap=40),
        ]

        allocations, unallocated = engine.alloc(request, items)

        self.assertEqual(len(allocations), 2)
        self.assertEqual(unallocated, 30)

    def test_missing_scope_cap_is_not_zero(self):
        request = {
            "budget_usd": "40",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
        }
        allocations, unallocated = engine.alloc(
            request,
            [candidate("ad_01", "scope_1", 5, scope_cap=None)],
        )

        self.assertEqual(allocations[0]["allocation_usd"], 40)
        self.assertEqual(unallocated, 0)

    def test_zero_ad_cap_blocks_funding(self):
        request = {
            "budget_usd": "40",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
        }
        allocations, unallocated = engine.alloc(
            request,
            [candidate("ad_01", "scope_1", 5, scope_cap=40, ad_cap=0)],
        )

        self.assertEqual(allocations, [])
        self.assertEqual(unallocated, 40)

    def test_remaining_capacity_limits_projected_spend(self):
        request = {
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
        }
        allocations, unallocated = engine.alloc(
            request,
            [
                candidate(
                    "ad_01",
                    "scope_1",
                    5,
                    scope_cap=100,
                    ad_cap=100,
                    outcomes=10,
                    spend=50,
                    remaining_capacity=4,
                )
            ],
        )

        self.assertEqual(allocations[0]["allocation_usd"], 20)
        self.assertEqual(unallocated, 80)

    def test_pending_and_failed_secondary_candidates_are_not_funded(self):
        request = {
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "secondary_metric": "return_rate",
        }
        items = [
            candidate(
                "ad_pending",
                "scope_1",
                1,
                scope_cap=100,
                secondary_status="pending",
                secondary_pass=None,
            ),
            candidate(
                "ad_failed",
                "scope_2",
                2,
                scope_cap=100,
                secondary_pass=False,
            ),
        ]

        allocations, unallocated = engine.alloc(request, items)
        self.assertEqual(allocations, [])
        self.assertEqual(unallocated, 100)

    def test_secondary_threshold_includes_equality(self):
        self.assertIs(engine.compare(5, "<=", 5), True)
        self.assertIs(engine.compare(5, ">=", 5), True)
        self.assertIs(engine.compare(4.99, ">=", 5), False)


class ReferenceCaseTests(unittest.TestCase):
    def test_all_supplied_reference_allocations(self):
        _, data = engine.load()
        with (ROOT / "dataset" / "sample_marketing_requests.csv").open(
            encoding="utf-8-sig",
            newline="",
        ) as file:
            requests = list(csv.DictReader(file))
        with (ROOT / "dataset" / "sample_output.csv").open(
            encoding="utf-8-sig",
            newline="",
        ) as file:
            expected = {
                row["case_id"]: row
                for row in csv.DictReader(file)
            }

        self.assertEqual(len(requests), 37)
        self.assertEqual(set(expected), {r["case_id"] for r in requests})

        for request in requests:
            with self.subTest(case_id=request["case_id"]):
                actual, _ = engine.process(request, data)
                expected_row = expected[request["case_id"]]

                def allocations(row):
                    return sorted(
                        (
                            item["ad_variant_id"],
                            item["scope"]["scope_id"],
                            round(float(item["allocation_usd"]), 2),
                        )
                        for item in json.loads(row["allocations_json"])
                    )

                self.assertEqual(
                    allocations(actual),
                    allocations(expected_row),
                )
                self.assertEqual(
                    round(float(actual["unallocated_budget_usd"]), 2),
                    round(float(expected_row["unallocated_budget_usd"]), 2),
                )

    def test_test_proposals_use_rollout_residual_and_arm_costs(self):
        requests, data = engine.load()
        by_id = {request["case_id"]: request for request in requests}
        expected = {
            "case_121": (60.0, 62.0, True),
            "case_414": (60.0, 41.0, False),
            "case_122": (54.0, 37.0, False),
            "case_446": (54.0, 54.0, True),
            "case_374": (56.0, 37.0, False),
            "case_598": (56.0, 65.0, True),
        }

        for case_id, values in expected.items():
            with self.subTest(case_id=case_id):
                row, _ = engine.process(by_id[case_id], data)
                proposal = next(
                    item
                    for item in json.loads(row["comparisons_json"])
                    if item["status"] == "proposed"
                )
                self.assertEqual(
                    (
                        proposal["estimated_cost_usd"],
                        proposal["available_for_test_usd"],
                        proposal["fits_budget"],
                    ),
                    values,
                )

    def test_reference_experiment_budgets_include_surplus_and_shortfall(self):
        _, data = engine.load()
        with (ROOT / "dataset" / "sample_marketing_requests.csv").open(
            encoding="utf-8-sig",
            newline="",
        ) as file:
            requests = {
                row["case_id"]: row
                for row in csv.DictReader(file)
            }

        expected = {
            "case_636": (50.0, 60.0, True, 10.0, 0.0),
            "case_637": (50.0, 30.0, False, 0.0, 20.0),
        }
        for case_id, values in expected.items():
            with self.subTest(case_id=case_id):
                row, _ = engine.process(requests[case_id], data)
                proposal = next(
                    item
                    for item in json.loads(row["comparisons_json"])
                    if item["status"] == "proposed"
                )
                self.assertEqual(
                    (
                        proposal["estimated_cost_usd"],
                        proposal["available_for_test_usd"],
                        proposal["fits_budget"],
                        proposal["budget_headroom_usd"],
                        proposal["shortfall_usd"],
                    ),
                    values,
                )

    def test_sku_visual_limits_match_actual_image_assets(self):
        requests, data = engine.load()
        by_id = {request["case_id"]: request for request in requests}

        expectations = {
            "case_78": ("ad_219", "ad_218"),
            "case_588": ("ad_218", "ad_219"),
        }
        for case_id, (funded_ad, rejected_ad) in expectations.items():
            with self.subTest(case_id=case_id):
                row, _ = engine.process(by_id[case_id], data)
                allocations = json.loads(row["allocations_json"])
                metrics = {
                    item["ad_variant_id"]: item
                    for item in json.loads(row["decision_metrics_json"])
                }
                self.assertEqual(
                    [item["ad_variant_id"] for item in allocations],
                    [funded_ad],
                )
                self.assertTrue(
                    metrics[funded_ad]["creative_eligibility"]["compatible"]
                )
                self.assertFalse(
                    metrics[rejected_ad]["creative_eligibility"]["compatible"]
                )
                self.assertTrue(
                    any(
                        ref["source_id"].startswith("ad-limit_")
                        for ref in json.loads(row["evidence_refs_json"])
                    )
                )

    def test_missing_signed_economics_remain_explicitly_unallocated(self):
        requests, data = engine.load()
        by_id = {request["case_id"]: request for request in requests}
        cases = [
            "case_59",
            "case_145",
            "case_245",
            "case_282",
            "case_291",
            "case_343",
            "case_346",
            "case_470",
            "case_518",
            "case_626",
        ]

        for case_id in cases:
            with self.subTest(case_id=case_id):
                row, _ = engine.process(by_id[case_id], data)
                self.assertEqual(json.loads(row["allocations_json"]), [])
                self.assertIn(
                    "signed per-outcome contribution values",
                    row["rationale"],
                )
                for metric in json.loads(row["decision_metrics_json"]):
                    self.assertIsNone(metric["primary"]["value"])
                    self.assertEqual(metric["primary"]["status"], "unavailable")


if __name__ == "__main__":
    unittest.main()
