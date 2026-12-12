"""Independent structural, eligibility, budget, and evidence checks."""

import csv
import importlib.util
import json
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "dataset"
OUT = ROOT / "output.csv"
REPORT = Path(__file__).resolve().parent / "evaluation.md"
EXPECTED = [
    "case_id",
    "allocations_json",
    "unallocated_budget_usd",
    "decision_metrics_json",
    "creative_recommendations_json",
    "comparisons_json",
    "evidence_refs_json",
    "rationale",
]
JSON_COLUMNS = EXPECTED[1:2] + EXPECTED[3:7]


def load_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def load_table(database, table):
    with closing(sqlite3.connect(database)) as connection:
        columns = [
            item[1]
            for item in connection.execute(
                f'PRAGMA table_info("{table}")'
            )
        ]
        if not columns:
            return []
        return [
            dict(zip(columns, row))
            for row in connection.execute(
                f'SELECT * FROM "{table}"'
            )
        ]


def number(value):
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if result == result and abs(result) != float("inf") else None


def on_or_before(value, cutoff):
    return bool(value and cutoff and str(value)[:10] <= str(cutoff)[:10])


def latest_limit(scope_id, ad_id, cutoff, limits):
    records = [
        item
        for item in limits
        if (
            item.get("scope_id") == scope_id
            and item.get("ad_id") == ad_id
            and on_or_before(item.get("effective_on"), cutoff)
            and on_or_before(item.get("reported_on"), cutoff)
        )
    ]
    return max(
        records,
        key=lambda item: (
            item.get("effective_on") or "",
            item.get("reported_on") or "",
            item.get("limit_id") or "",
        ),
        default=None,
    )


def historic_outcome_rate(request, scope_id, ad_id, deliveries, outcomes):
    spend_total = 0.0
    outcome_total = 0.0
    reports_by_delivery = defaultdict(list)
    for report in outcomes:
        reports_by_delivery[report["delivery_id"]].append(report)

    for delivery in deliveries:
        if (
            delivery.get("scope_id") != scope_id
            or delivery.get("ad_id") != ad_id
            or not on_or_before(
                delivery.get("delivery_date"),
                request.get("as_of"),
            )
        ):
            continue

        spend = number(delivery.get("spend_usd"))
        if spend is None or spend < 0:
            continue

        reports = [
            report
            for report in reports_by_delivery.get(
                delivery["delivery_id"],
                [],
            )
            if (
                report.get("event") == request.get("success_event")
                and report.get("stage") == "outcome"
                and on_or_before(
                    report.get("reported_on"),
                    request.get("as_of"),
                )
            )
        ]
        report = max(
            reports,
            key=lambda item: (
                item.get("reported_on") or "",
                item.get("report_id") or "",
            ),
            default=None,
        )
        if report is None:
            continue

        count = number(report.get("count"))
        if (
            count is None
            or count < 0
            or (
                report.get("settles_on")
                and not on_or_before(
                    report.get("settles_on"),
                    request.get("as_of"),
                )
            )
        ):
            continue

        spend_total += spend
        outcome_total += count

    if spend_total <= 0:
        return None
    return outcome_total / spend_total


def check_sample_references():
    spec = importlib.util.spec_from_file_location(
        "campaign_engine_for_evaluation",
        ROOT / "code" / "main.py",
    )
    engine = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(engine)
    _, data = engine.load()
    requests = load_csv(DATA / "sample_marketing_requests.csv")
    expected = {
        row["case_id"]: row
        for row in load_csv(DATA / "sample_output.csv")
    }

    matches = 0
    priced_proposal_matches = 0
    priced_proposal_total = 0
    for request in requests:
        actual, _ = engine.process(request, data)
        reference = expected[request["case_id"]]

        def allocations(row):
            return sorted(
                (
                    item["ad_variant_id"],
                    item["scope"]["scope_id"],
                    round(float(item["allocation_usd"]), 2),
                )
                for item in json.loads(row["allocations_json"])
            )

        if (
            allocations(actual) == allocations(reference)
            and round(float(actual["unallocated_budget_usd"]), 2)
            == round(float(reference["unallocated_budget_usd"]), 2)
        ):
            matches += 1

        reference_proposals = [
            item
            for item in json.loads(reference["comparisons_json"])
            if (
                item.get("status") == "proposed"
                and "estimated_cost_usd" in item
            )
        ]
        if reference_proposals:
            priced_proposal_total += 1
            actual_proposals = [
                item
                for item in json.loads(actual["comparisons_json"])
                if item.get("status") == "proposed"
            ]
            if actual_proposals:
                actual_proposal = actual_proposals[-1]
                reference_proposal = reference_proposals[-1]
                if all(
                    actual_proposal.get(key) == reference_proposal.get(key)
                    for key in (
                        "estimated_cost_usd",
                        "available_for_test_usd",
                        "fits_budget",
                    )
                ):
                    priced_proposal_matches += 1

    return (
        matches,
        len(requests),
        priced_proposal_matches,
        priced_proposal_total,
    )


def main():
    requests = load_csv(DATA / "marketing_requests.csv")
    request_by_id = {row["case_id"]: row for row in requests}
    output = load_csv(OUT)
    with OUT.open(encoding="utf-8-sig", newline="") as file:
        headers = next(csv.reader(file), [])

    scopes = load_table(DATA / "case_scopes.sqlite", "case_scopes")
    ads = load_table(DATA / "ads.sqlite", "ads")
    deliveries = load_table(
        DATA / "delivery_report.sqlite",
        "delivery_report",
    )
    outcomes = load_table(
        DATA / "outcome_reports.sqlite",
        "outcome_reports",
    )
    secondary = load_table(
        DATA / "secondary_reports.sqlite",
        "secondary_reports",
    )
    videos = load_table(
        DATA / "video_segment_metrics.sqlite",
        "video_segment_metrics",
    )
    comparisons = load_table(DATA / "ab_tests.sqlite", "ab_tests")
    limits = load_table(DATA / "ad_limits.sqlite", "ad_limits")

    scopes_by_id = {item["scope_id"]: item for item in scopes}
    ads_by_id = {item["ad_id"]: item for item in ads}
    source_ids = set(request_by_id)
    source_ids.update(item["scope_id"] for item in scopes)
    source_ids.update(item["ad_id"] for item in ads)
    source_ids.update(item["delivery_id"] for item in deliveries)
    source_ids.update(item["report_id"] for item in outcomes)
    source_ids.update(item["report_id"] for item in secondary)
    source_ids.update(item["segment_report_id"] for item in videos)
    source_ids.update(item["comparison_id"] for item in comparisons)
    source_ids.update(item["limit_id"] for item in limits)

    errors_by_case = defaultdict(list)
    seen = set()
    totals = {
        "budget": 0.0,
        "allocated": 0,
        "fully_unallocated": 0,
        "partially_unallocated": 0,
        "fully_allocated": 0,
        "evidence_refs": 0,
    }
    if headers != EXPECTED:
        raise SystemExit(f"Header mismatch: {headers}")
    if len(requests) != 500:
        raise SystemExit(f"Expected 500 requests, found {len(requests)}")
    if len(request_by_id) != len(requests):
        raise SystemExit("Duplicate case IDs found in source requests")

    for row in output:
        case_id = row.get("case_id", "")
        request = request_by_id.get(case_id)
        errors = errors_by_case[case_id]
        if request is None:
            errors.append("case_id is not present in the scored requests")
            continue
        if case_id in seen:
            errors.append("duplicate case_id")
        seen.add(case_id)

        parsed = {}
        for column in JSON_COLUMNS:
            try:
                parsed[column] = json.loads(row.get(column, ""))
                if (
                    not isinstance(parsed[column], list)
                    or any(not isinstance(item, dict) for item in parsed[column])
                ):
                    errors.append(f"{column} must be an array of objects")
            except (TypeError, json.JSONDecodeError):
                errors.append(f"{column} contains invalid JSON")

        if any(column not in parsed for column in JSON_COLUMNS):
            continue

        allocations = parsed["allocations_json"]
        metrics = parsed["decision_metrics_json"]
        evidence = parsed["evidence_refs_json"]
        spent = 0.0
        spent_by_scope = defaultdict(float)
        used_pairs = set()
        metric_by_pair = {}
        for metric in metrics:
            try:
                metric_by_pair[
                    (
                        metric["scope"]["scope_id"],
                        metric["ad_variant_id"],
                    )
                ] = metric
            except (KeyError, TypeError):
                errors.append("decision metric is missing ad/scope identifiers")

        for allocation in allocations:
            try:
                ad_id = allocation["ad_variant_id"]
                scope_id = allocation["scope"]["scope_id"]
                amount = number(allocation["allocation_usd"])
            except (KeyError, TypeError):
                errors.append("allocation is missing ad, scope, or amount")
                continue
            if amount is None or amount <= 0:
                errors.append("allocation amount must be positive and finite")
                continue
            pair = (scope_id, ad_id)
            if pair in used_pairs:
                errors.append(f"duplicate ad/scope allocation: {pair}")
            used_pairs.add(pair)
            spent += amount
            spent_by_scope[scope_id] += amount
            totals["allocated"] += amount

            scope = scopes_by_id.get(scope_id)
            ad = ads_by_id.get(ad_id)
            if (
                scope is None
                or scope.get("case_id") != case_id
                or number(scope.get("eligible")) != 1
            ):
                errors.append(f"ineligible or foreign scope {scope_id}")
            if (
                ad is None
                or ad.get("ad_source") != "campaign"
                or ad.get("campaign_id") != request["campaign_id"]
            ):
                errors.append(f"ineligible or foreign campaign ad {ad_id}")

            metric = metric_by_pair.get(pair)
            if metric is None:
                errors.append(f"allocation lacks decision metrics for {pair}")
            else:
                primary = metric.get("primary", {})
                secondary_metric = metric.get("secondary", {})
                if (
                    primary.get("status") != "confirmed"
                    or number(primary.get("value")) is None
                ):
                    errors.append(f"allocation lacks confirmed primary evidence: {pair}")
                if request.get("secondary_metric") and (
                    secondary_metric.get("status") != "confirmed"
                    or secondary_metric.get("meets_limit") is not True
                ):
                    errors.append(f"allocation fails the secondary constraint: {pair}")
                if (
                    metric.get("creative_eligibility", {}).get("compatible")
                    is False
                ):
                    errors.append(
                        f"allocation violates the active creative restriction: {pair}"
                    )

            limit = latest_limit(
                scope_id,
                ad_id,
                request.get("as_of"),
                limits,
            )
            if limit:
                ad_cap = number(limit.get("max_spend_usd"))
                if ad_cap is not None and amount > ad_cap + 0.01:
                    errors.append(f"ad-specific cap exceeded for {pair}")

                capacity = number(limit.get("remaining_capacity"))
                if capacity is not None:
                    rate = historic_outcome_rate(
                        request,
                        scope_id,
                        ad_id,
                        deliveries,
                        outcomes,
                    )
                    if rate is None or amount * rate > capacity + 0.01:
                        errors.append(f"remaining capacity exceeded or unsupported for {pair}")

        for scope_id, amount in spent_by_scope.items():
            scope = scopes_by_id.get(scope_id)
            if scope is None:
                continue
            scope_cap = number(scope.get("max_spend_usd"))
            if scope_cap is not None and amount > scope_cap + 0.01:
                errors.append(f"aggregate scope cap exceeded for {scope_id}")

        budget = number(request.get("budget_usd"))
        unallocated = number(row.get("unallocated_budget_usd"))
        if budget is None or unallocated is None or unallocated < 0:
            errors.append("budget or unallocated amount is invalid")
        elif abs(spent + unallocated - budget) > 0.02:
            errors.append(
                f"budget does not reconcile: ${spent:.2f} + "
                f"${unallocated:.2f} != ${budget:.2f}"
            )
        else:
            totals["budget"] += budget

        if not row.get("rationale", "").strip():
            errors.append("missing rationale")

        for reference in evidence:
            source_id = reference.get("source_id")
            if not source_id or source_id not in source_ids:
                errors.append(f"evidence source ID does not exist: {source_id}")
            elif not reference.get("detail", "").strip():
                errors.append(f"evidence reference has no supporting detail: {source_id}")
            else:
                totals["evidence_refs"] += 1

        for metric in metrics:
            secondary_metric = metric.get("secondary", {})
            meets = secondary_metric.get("meets_limit")
            status = secondary_metric.get("status")
            if meets is not None and status != "confirmed":
                errors.append("secondary pass/fail asserted without confirmed status")
            if meets is not None and number(secondary_metric.get("value")) is None:
                errors.append("secondary pass/fail asserted without a measured value")

        for comparison in parsed["comparisons_json"]:
            status = comparison.get("status")
            comparison_id = comparison.get("comparison_id")
            if status == "analyzed" and comparison_id not in source_ids:
                errors.append("analyzed comparison references an unknown comparison ID")
            if status == "proposed" and comparison_id is not None:
                errors.append("proposed comparison must use a null comparison_id")
            if "estimated_cost_usd" in comparison:
                estimated = number(comparison.get("estimated_cost_usd"))
                available = number(comparison.get("available_for_test_usd"))
                fits = comparison.get("fits_budget")
                if estimated is None or available is None or not isinstance(fits, bool):
                    errors.append("priced proposal is missing valid feasibility fields")
                elif fits != (estimated <= available + 0.001):
                    errors.append("priced proposal has inconsistent fits_budget")

        if not allocations and unallocated and unallocated > 0:
            totals["fully_unallocated"] += 1
        elif allocations and unallocated and unallocated > 0:
            totals["partially_unallocated"] += 1
        elif unallocated == 0:
            totals["fully_allocated"] += 1

    for case_id in sorted(set(request_by_id) - seen):
        errors_by_case[case_id].append("missing scored case")

    verdicts = [
        (case_id, errors)
        for case_id, errors in sorted(errors_by_case.items())
    ]
    passed = sum(not errors for _, errors in verdicts)
    failed = sum(bool(errors) for _, errors in verdicts)
    (
        sample_matches,
        sample_total,
        priced_matches,
        priced_total,
    ) = check_sample_references()
    output_by_id = {row.get("case_id"): row for row in output}
    unallocated_reasons = defaultdict(int)
    for case_id in request_by_id:
        row = output_by_id.get(case_id)
        if row and not json.loads(row.get("allocations_json") or "[]"):
            rationale = row.get("rationale", "").casefold()
            if "signed per-outcome contribution values" in rationale:
                reason = "missing signed contribution evidence"
            elif "secondary limit" in rationale:
                reason = "secondary constraint not passed"
            elif "confirmed positive qualifying outcomes" in rationale:
                reason = "no confirmed positive primary outcomes"
            else:
                reason = "other eligibility or economic constraint"
            unallocated_reasons[reason] += 1

    lines = [
        "# Evaluation report",
        "",
        "## Full scored-run checks",
        "",
        f"- Requests in source: **{len(requests)}**",
        f"- Output records: **{len(output)}**",
        f"- Unique request IDs covered: **{len(seen & set(request_by_id))} / {len(requests)}**",
        f"- Cases passing automated integrity and constraint checks: **{passed}**",
        f"- Cases with one or more automated failures: **{failed}**",
        f"- Fully unallocated cases: **{totals['fully_unallocated']}**",
        f"- Partially unallocated cases: **{totals['partially_unallocated']}**",
        f"- Fully allocated cases: **{totals['fully_allocated']}**",
        f"- Total allocated budget: **${totals['allocated']:.2f}**",
        f"- Total request budget: **${totals['budget']:.2f}**",
        f"- Evidence references checked: **{totals['evidence_refs']}**",
        "- Unallocated-case reasons: "
        + "; ".join(
            f"{count} {reason}"
            for reason, count in sorted(unallocated_reasons.items())
        ),
        "",
        "## Supplied reference-case comparison",
        "",
        f"- Exact allocation and unallocated-budget matches: **{sample_matches} / {sample_total}**.",
        f"- Priced A/B feasibility matches for worked examples: **{priced_matches} / {priced_total}**.",
        "- This is a comparison against the 37 supplied worked examples, not an independent 500-case accuracy score and not the official challenge evaluator.",
        "",
        "## Evaluation scope and limitations",
        "",
        "Automated checks cover the output header and row coverage, JSON arrays, positive allocations, budget reconciliation, campaign-ad and scope eligibility, aggregate scope caps, date-applicable advertisement limits, remaining-capacity projections, confirmed primary evidence, secondary-limit compliance, explicit creative restrictions, priced-test feasibility consistency, evidence source IDs, and rationale presence. The supplied sample comparison checks all 37 allocation/residual decisions and the priced feasibility fields in worked tests. These checks do not prove global optimality or establish a 90% overall decision-quality score; other creative and test-recommendation semantics still require domain or official-evaluator review.",
        "",
        "## Per-case verdicts",
        "",
        "| Case | Verdict | Findings |",
        "|---|---|---|",
    ]
    for case_id, errors in verdicts:
        row = output_by_id.get(case_id, {})
        rationale = row.get("rationale", "").replace("|", "/")
        lines.append(
            f"| {case_id} | {'FAIL' if errors else 'PASS'} | "
            f"{'; '.join(errors) if errors else 'Automated integrity and constraint checks passed'} "
            f"Decision: {rationale} |"
        )
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(
        f"Evaluation written: {REPORT}\n"
        f"PASS={passed} FAIL={failed} "
        f"FULLY_UNALLOCATED={totals['fully_unallocated']} "
        f"REFERENCE_MATCH={sample_matches}/{sample_total} "
        f"PRICED_TEST_MATCH={priced_matches}/{priced_total}"
    )
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
