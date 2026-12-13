import csv
import importlib.util
import json
import re
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code"))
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
    def test_blank_incentive_is_distinguished_from_known_zero(self):
        request = {
            "question": "",
            "outcome_value_usd": "26",
            "incentive_cost_usd": "",
        }
        self.assertEqual(engine.contribution(request, "ad_01"), 26)
        self.assertEqual(
            engine.contribution_details(request, "ad_01")[
                "incentive_cost_status"
            ],
            "unspecified_no_cost_indicated",
        )
        request["incentive_cost_usd"] = "0"
        self.assertEqual(
            engine.contribution_details(request, "ad_01")[
                "incentive_cost_status"
            ],
            "known_zero",
        )

    def test_unpriced_pre_incentive_terms_do_not_become_net_value(self):
        request = {
            "question": (
                "Use the signed contribution before the per-order incentive."
            ),
            "outcome_value_usd": "26",
            "incentive_cost_usd": "",
        }
        self.assertIsNone(engine.contribution(request, "ad_01"))
        self.assertEqual(
            engine.contribution_details(request, "ad_01")["status"],
            "unknown_incentive_cost",
        )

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

    def test_signed_contribution_requires_effective_and_reported_dates(self):
        data = {
            "limits_by_pair": {
                ("scope_1", "ad_1"): [
                    {
                        "limit_id": "valid",
                        "effective_on": "2026-01-01",
                        "reported_on": "2026-01-01",
                        "reason": (
                            "Signed account finance terms for this booking. "
                            "Contribution is $5.00 per qualifying order."
                        ),
                    },
                    {
                        "limit_id": "future_effective",
                        "effective_on": "2026-02-01",
                        "reported_on": "2026-01-02",
                        "reason": (
                            "Signed account finance terms for this booking. "
                            "Contribution is $9.00 per qualifying order."
                        ),
                    },
                    {
                        "limit_id": "reported_late",
                        "effective_on": "2026-01-01",
                        "reported_on": "2026-02-01",
                        "reason": (
                            "Signed account finance terms for this booking. "
                            "Contribution is $12.00 per qualifying order."
                        ),
                    },
                ]
            }
        }
        selected = engine.signed_limit_contribution_record(
            "scope_1",
            "ad_1",
            "2026-01-15",
            data,
        )
        self.assertEqual(selected["record"]["limit_id"], "valid")
        self.assertEqual(selected["value"], 5.0)

    def test_latest_requires_matching_secondary_window(self):
        reports = [
            {
                "report_id": "window_7",
                "reported_on": "2026-01-01",
                "window_days": 7,
                "numerator": 1,
                "denominator": 10,
            },
            {
                "report_id": "window_14",
                "reported_on": "2026-01-02",
                "window_days": 14,
                "numerator": 2,
                "denominator": 20,
            },
        ]
        self.assertEqual(
            engine.latest(reports, "2026-01-03", 7)["report_id"],
            "window_7",
        )
        self.assertIsNone(
            engine.latest(reports, "2026-01-03", 30)
        )

    def test_minimum_outcomes_and_single_booking_restrictions(self):
        request = {
            "as_of": "2026-01-01",
            "decision_deadline": "2026-01-02",
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
            "question": (
                "Require at least 9 confirmed outcomes before funding an "
                "unproven option. Book at most one complete block."
            ),
        }
        aggregates = [
            candidate("ad_1", "scope_1", 4, scope_cap=100, outcomes=8),
            candidate("ad_2", "scope_2", 5, scope_cap=100, outcomes=12),
        ]
        allocations, remaining = engine.alloc(request, aggregates)
        self.assertEqual(len(allocations), 1)
        self.assertEqual(allocations[0]["ad_variant_id"], "ad_2")
        self.assertEqual(remaining, 0)

    def test_expired_decision_deadline_blocks_allocation(self):
        request = {
            "as_of": "2026-01-03",
            "decision_deadline": "2026-01-02",
            "budget_usd": "100",
            "objective": "cost_per_outcome",
            "secondary_metric": "",
        }
        allocations, remaining = engine.alloc(
            request,
            [candidate("ad_1", "scope_1", 4, scope_cap=100)],
        )
        self.assertEqual(allocations, [])
        self.assertEqual(remaining, 100)

    def test_whole_outcome_projection_uses_floor_without_rounding_up(self):
        item = {"spend": 58, "outcomes": 19}
        self.assertEqual(
            engine.projected_whole_outcomes(item, 50),
            16,
        )
        self.assertEqual(
            engine.projected_whole_outcomes(item, 2),
            0,
        )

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
    def test_case_164_and_323_select_signed_seven_day_reconciliations(self):
        requests, data = engine.load()
        by_id = {request["case_id"]: request for request in requests}
        expected = {
            "case_164": ("delivery_923", "outcome-report_1879", 23),
            "case_323": ("delivery_1061", "outcome-report_2200", 13),
        }
        for case_id, (delivery_id, report_id, count) in expected.items():
            with self.subTest(case_id=case_id):
                request = by_id[case_id]
                result = engine.primary_report(
                    delivery_id,
                    request["success_event"],
                    request["as_of"],
                    data,
                    engine._requested_window_days(request),
                )
                self.assertEqual(result["status"], "confirmed")
                self.assertEqual(result["value"], count)
                self.assertEqual(result["report"]["report_id"], report_id)
                self.assertEqual(result["authority"], 3)
                self.assertEqual(result["required_window_days"], 7)
                self.assertNotEqual(
                    result["report"]["report_id"],
                    "outcome-report_5212",
                )
                row, trace = engine.process(request, data)
                self.assertIn(
                    report_id,
                    {
                        ref["source_id"]
                        for ref in json.loads(row["evidence_refs_json"])
                    },
                )
                audit = trace["decision_audit"]["candidate_evaluations"]
                self.assertTrue(any(
                    source["report_id"] == report_id
                    and source["measurement_window_days"] == 7
                    for candidate_audit in audit
                    for source in candidate_audit["primary_evidence"]
                ))

    def test_operational_snapshot_is_pending_without_authoritative_evidence(self):
        data = {
            "outcomes_by_delivery": {
                "delivery_1": [
                    {
                        "report_id": "signed_future",
                        "event": "purchase",
                        "stage": "outcome",
                        "count": 12,
                        "reported_on": "2026-01-03",
                        "measurement_definition": (
                            "Signed seven-day reconciliation."
                        ),
                    },
                    {
                        "report_id": "dashboard",
                        "event": "purchase",
                        "stage": "outcome",
                        "count": 20,
                        "reported_on": "2026-01-02",
                        "measurement_definition": (
                            "Operational dashboard export."
                        ),
                    },
                ]
            }
        }
        result = engine.primary_report(
            "delivery_1",
            "purchase",
            "2026-01-02",
            data,
        )
        self.assertEqual(result["status"], "pending")
        self.assertIsNone(result["value"])
        self.assertEqual(result["report"]["report_id"], "dashboard")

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

    def test_signed_limit_economics_are_recovered_with_provenance(self):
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
            "case_518",
            "case_626",
        ]

        for case_id in cases:
            with self.subTest(case_id=case_id):
                row, _ = engine.process(by_id[case_id], data)
                allocations = json.loads(row["allocations_json"])
                self.assertEqual(len(allocations), 1)
                self.assertGreater(allocations[0]["allocation_usd"], 0)
                winning_ad = allocations[0]["ad_variant_id"]
                metric = next(
                    item
                    for item in json.loads(row["decision_metrics_json"])
                    if item["ad_variant_id"] == winning_ad
                )
                self.assertEqual(
                    metric["financial_evaluation"]["status"],
                    "confirmed",
                )
                source_id = metric["financial_evaluation"]["source_id"]
                self.assertTrue(source_id.startswith("ad-limit_"))
                self.assertTrue(
                    any(
                        ref["source_id"] == source_id
                        and "Signed approved contribution" in ref["detail"]
                        for ref in json.loads(row["evidence_refs_json"])
                    )
                )

    def test_signed_contribution_with_negative_projected_value_stays_unallocated(self):
        requests, data = engine.load()
        request = next(
            item for item in requests if item["case_id"] == "case_470"
        )
        row, _ = engine.process(request, data)
        self.assertEqual(json.loads(row["allocations_json"]), [])
        metrics = json.loads(row["decision_metrics_json"])
        self.assertTrue(metrics)
        self.assertTrue(all(
            item["financial_evaluation"]["status"] == "confirmed"
            and item["projection"]["net_value_usd"] < 0
            for item in metrics
        ))
        self.assertIn("no candidate has positive net value", row["rationale"])


class EvidenceAgentTests(unittest.TestCase):
    def test_explicit_delivery_retrieval_uses_cutoff_valid_records(self):
        request = {
            "case_id": "case_1",
            "campaign_id": "campaign_1",
            "success_event": "purchase",
            "secondary_metric": "return_rate",
            "as_of": "2026-03-01",
        }
        data = {
            "scopes_by_case": {
                "case_1": [{
                    "scope_id": "scope_1",
                    "eligible": "1",
                }]
            },
            "deliveries_by_id": {
                "delivery_1": {
                    "delivery_id": "delivery_1",
                    "delivery_date": "2026-02-01",
                    "scope_id": "scope_1",
                    "ad_id": "ad_1",
                    "spend_usd": "40",
                }
            },
            "ads": {
                "ad_1": {
                    "ad_id": "ad_1",
                    "ad_source": "campaign",
                    "campaign_id": "campaign_1",
                }
            },
            "outcomes_by_delivery": {
                "delivery_1": [{
                    "event": "purchase",
                    "stage": "outcome",
                    "reported_on": "2026-02-10",
                    "settles_on": "2026-02-12",
                    "count": "4",
                    "report_id": "outcome_1",
                }]
            },
            "secondary_by_delivery": {
                "delivery_1": [{
                    "metric": "return_rate",
                    "reported_on": "2026-02-10",
                    "settles_on": "2026-02-12",
                    "numerator": "2",
                    "denominator": "100",
                    "report_id": "secondary_1",
                }]
            },
        }

        result = engine.retrieve_explicit_deliveries(
            request,
            ["delivery_1", "delivery_missing"],
            data,
        )
        reference, missing = result["records"]
        self.assertEqual(reference["status"], "reference")
        self.assertEqual(reference["metrics"]["outcomes"], 4)
        self.assertEqual(reference["metrics"]["cost_per_outcome_usd"], 10)
        self.assertEqual(reference["metrics"]["secondary_value_pct"], 2)
        self.assertTrue(reference["comparability"]["campaign_owned"])
        self.assertEqual(missing["status"], "unavailable")
        self.assertIn("delivery_1", result["source_ids"])
        self.assertNotIn("delivery_missing", result["source_ids"])

    def test_peer_creative_lookup_returns_actual_copy_without_performance_claims(self):
        data = {
            "ads": {
                "peer_ad": {
                    "ad_id": "peer_ad",
                    "brand": "North Star",
                    "ad_source": "peer",
                    "ad_copy": "Free delivery on first order",
                    "cta": "Shop now",
                    "media_path": "media/peer.jpg",
                }
            }
        }
        analysis = engine.understand_request(
            {
                "question": "Compare North Star's offer copy",
                "objective": "cost_per_outcome",
            },
            data,
        )
        peer = engine.retrieve_peer_creatives(
            analysis["mentioned_peer_brands"],
            data,
        )
        recommendations = engine.peer_creative_recommendations(peer)
        self.assertEqual(peer["records"][0]["ad_copy"], "Free delivery on first order")
        self.assertEqual(recommendations[0]["source_id"], "peer_ad")
        self.assertIn("verify all offer terms", recommendations[0]["proposed_change"])
        self.assertIn("does not establish comparative performance", recommendations[0]["reason"])

    def test_tool_timeout_is_recorded_and_duplicate_calls_are_rejected(self):
        workflow = {
            "tool_calls": [],
            "investigation": {"stop_reason": "applicable tools exhausted"},
        }
        executed = set()

        def slow_tool():
            time.sleep(0.03)
            return {"status": "available", "source_ids": []}

        with patch.object(engine, "AGENT_TOOL_TIMEOUT_SECONDS", 0.001):
            result = engine.invoke_agent_tool(
                "slow_tool",
                slow_tool,
                "Exercise timeout handling.",
                workflow,
                executed,
            )
        self.assertEqual(result["status"], "timeout")
        self.assertEqual(workflow["tool_calls"][0]["status"], "timeout")
        with self.assertRaises(RuntimeError):
            engine.invoke_agent_tool(
                "slow_tool",
                lambda: {"status": "available"},
                "Duplicate call must fail.",
                workflow,
                executed,
            )

    def test_real_request_runs_bounded_unique_agent_tools_and_reference_review(self):
        requests, data = engine.load()
        request = next(
            item
            for item in requests
            if re.search(
                r"\bdelivery_[A-Za-z0-9_-]+\b",
                item.get("question", ""),
            )
        )
        row, trace = engine.process(request, data)
        workflow = trace["agent_workflow"]
        calls = workflow["tool_calls"]
        requested = re.findall(
            r"\bdelivery_[A-Za-z0-9_-]+\b",
            request["question"],
        )
        references = {
            item.get("reference_delivery_id")
            for item in json.loads(row["comparisons_json"])
            if item.get("reference_delivery_id")
        }

        self.assertLessEqual(len(calls), engine.MAX_AGENT_TOOL_CALLS)
        self.assertEqual(
            len(calls),
            len({item["name"] for item in calls}),
        )
        self.assertEqual(
            workflow["tool_selection"]["selected"],
            [item["name"] for item in calls],
        )
        self.assertTrue(
            all(isinstance(item.get("result_summary"), dict) for item in calls)
        )
        self.assertIn(
            "explicit_delivery_reference_retrieval",
            {item["name"] for item in calls},
        )
        self.assertTrue(set(requested).issubset(references))
        self.assertEqual(workflow["validation"]["budget_scope"]["status"], "passed")
        self.assertEqual(workflow["validation"]["evidence"]["status"], "passed")

    def test_eda_context_is_optional_and_does_not_change_allocations(self):
        requests, data = engine.load()
        request = dict(requests[0])
        request["question"] += " Include a future A/B test."
        unavailable_warehouse = ROOT / "artifacts" / "missing-test-warehouse.sqlite"
        with patch.object(engine, "WAREHOUSE", unavailable_warehouse):
            baseline_row, _ = engine.process(request, data)

        with tempfile.NamedTemporaryFile(suffix=".sqlite") as warehouse_file:
            with patch.object(
                engine,
                "WAREHOUSE",
                Path(warehouse_file.name),
            ), patch.object(
                engine,
                "retrieve_materialized_eda",
                return_value={
                    "status": "available",
                    "records": [{
                        "ad_id": "context_only",
                        "confirmed_outcomes": 999999,
                    }],
                    "source_ids": [],
                    "policy_effect": "context_only",
                },
            ):
                enriched_row, trace = engine.process(request, data)

        self.assertEqual(
            baseline_row["allocations_json"],
            enriched_row["allocations_json"],
        )
        self.assertEqual(
            baseline_row["unallocated_budget_usd"],
            enriched_row["unallocated_budget_usd"],
        )
        workflow = trace["agent_workflow"]
        self.assertEqual(
            workflow["investigation"]["analytics_context"]["status"],
            "available",
        )
        self.assertEqual(
            workflow["investigation"]["analytics_context"]["policy_effect"],
            "context_only",
        )
        self.assertIn(
            "validated_eda_retrieval",
            {call["name"] for call in workflow["tool_calls"]},
        )

    def test_independent_validation_rejects_scope_or_ad_cap_overrun(self):
        request = {
            "budget_usd": "100",
            "secondary_metric": "",
            "as_of": "2026-03-01",
            "success_event": "purchase",
            "campaign_id": "campaign_1",
            "objective": "cost_per_outcome",
        }
        aggregate = {
            "ad_id": "ad_1",
            "scope_id": "scope_1",
            "scope": {
                "scope_id": "scope_1",
                "eligible": 1,
                "max_spend_usd": 50,
            },
            "ad": {
                "ad_source": "campaign",
                "campaign_id": "campaign_1",
            },
            "ad_limit": {"max_spend_usd": 30, "remaining_capacity": None},
            "primary_status": "confirmed",
            "outcomes": 10,
            "secondary_status": "unavailable",
            "secondary_pass": None,
            "creative_compatibility": {"compatible": True},
            "spend": 50,
            "records": [{
                "delivery_id": "delivery_1",
                "delivery": {
                    "delivery_date": "2026-02-01",
                    "spend_usd": 50,
                },
                "primary": {
                    "status": "confirmed",
                    "report": {
                        "event": "purchase",
                        "stage": "outcome",
                        "count": 10,
                        "reported_on": "2026-02-02",
                    },
                },
            }],
        }
        allocation = [{
            "ad_variant_id": "ad_1",
            "scope": {"scope_id": "scope_1"},
            "allocation_usd": 31,
        }]
        with self.assertRaisesRegex(ValueError, "ad cap"):
            engine.validate_decision(
                request,
                [],
                [aggregate],
                allocation,
                69,
            )


if __name__ == "__main__":
    unittest.main()
