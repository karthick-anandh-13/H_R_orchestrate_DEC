"""Independent structural, eligibility, budget, and evidence checks."""

import csv
import importlib.util
import json
import re
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "dataset"
OUT = ROOT / "output.csv"
REPORT = Path(__file__).resolve().parent / "evaluation.md"
TRACE = ROOT / "code" / "traces" / "scored_run.jsonl"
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


def report_authority(report):
    status = str(
        report.get("status")
        or report.get("confirmation_status")
        or ""
    ).casefold()
    definition = " ".join(
        str(report.get(field) or "")
        for field in (
            "measurement_definition",
            "report_type",
            "definition",
            "authority",
            "evidence_authority",
        )
    ).casefold()
    if status in {"pending", "provisional", "unconfirmed", "operational"}:
        return 0
    if re.search(
        r"\b(?:operational|dashboard|pending|provisional|unconfirmed|"
        r"unsettled|not final|estimate|forecast|model checks)\b",
        definition,
    ):
        return 0
    if (
        report.get("signed") in (1, True, "1", "true", "yes")
        or re.search(r"\b(?:signed|reconciliation|reconciled|audited)\b", definition)
    ):
        return 3
    if re.search(r"\b(?:final|settled|confirmed|verified)\b", definition):
        return 2
    return 1


def report_window_days(report):
    value = number(report.get("window_days"))
    if value is not None:
        return int(value)
    text = " ".join(
        str(report.get(field) or "")
        for field in (
            "measurement_definition",
            "report_type",
            "definition",
        )
    )
    match = re.search(r"\b(\d+|seven|fourteen|thirty)[ -]?day\b", text, re.I)
    if not match:
        return None
    token = match.group(1).casefold()
    return int(token) if token.isdigit() else {
        "seven": 7,
        "fourteen": 14,
        "thirty": 30,
    }.get(token)


def requested_window_days(question, secondary=False):
    if secondary:
        for sentence in re.split(r"(?<=[.!?])\s+", question):
            if re.search(
                r"\b(?:return|rejection|substitution|uninstall|failure|"
                r"no-show|cancellation|refund)\b",
                sentence,
                re.I,
            ):
                match = re.search(
                    r"\b(\d+|seven|fourteen|thirty)[ -]?day\b",
                    sentence,
                    re.I,
                )
                if match:
                    token = match.group(1).casefold()
                    return int(token) if token.isdigit() else {
                        "seven": 7,
                        "fourteen": 14,
                        "thirty": 30,
                    }.get(token)
        return None
    if re.search(r"\b(?:signed|latest|authoritative)\b", question, re.I):
        for sentence in re.split(r"(?<=[.!?])\s+", question):
            if re.search(
                r"\b(?:reconciliation|measurement window|outcome window)\b",
                sentence,
                re.I,
            ):
                match = re.search(
                    r"\b(\d+|seven|fourteen|thirty)[ -]?day\b",
                    sentence,
                    re.I,
                )
                if match:
                    token = match.group(1).casefold()
                    return int(token) if token.isdigit() else {
                        "seven": 7,
                        "fourteen": 14,
                        "thirty": 30,
                    }.get(token)
    return None


def request_minimum(question):
    match = re.search(
        r"\b(?:require(?:s|d)?\s+)?(?:at least|minimum of)\s+"
        r"(\d+)\s+confirmed\s+(?:qualifying\s+)?outcomes?\b",
        question,
        re.I,
    )
    return int(match.group(1)) if match else None


def request_allows_one(question):
    return bool(
        re.search(
            r"\b(?:at most|only|just)\s+one\b.{0,100}"
            r"\b(?:block|booking|placement|reservation|slot)\b",
            question,
            re.I,
        )
        or re.search(
            r"\b(?:run|take|book|reserve|buy|choose|select|commit|has|have)\b"
            r".{0,50}\b(?:only\s+|just\s+)?one(?:\s+more)?\b.{0,90}"
            r"\b(?:block|booking|placement|reservation|slot)\b",
            question,
            re.I,
        )
    )


def referenced_outcome_count(
    request,
    scope_id,
    ad_id,
    evidence_ids,
    deliveries,
    outcomes_by_delivery,
):
    required_window = requested_window_days(request.get("question", ""))
    total = 0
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
        reports = [
            report
            for report in outcomes_by_delivery.get(
                delivery.get("delivery_id"),
                [],
            )
            if (
                report.get("report_id") in evidence_ids
                and report.get("event") == request.get("success_event")
                and report.get("stage") == "outcome"
                and on_or_before(
                    report.get("reported_on"),
                    request.get("as_of"),
                )
                and (
                    not required_window
                    or report_window_days(report) == required_window
                )
            )
        ]
        report = max(
            reports,
            key=lambda item: (
                report_authority(item),
                item.get("reported_on") or "",
                item.get("report_id") or "",
            ),
            default=None,
        )
        if (
            report is None
            or report_authority(report) == 0
            or (
                report.get("settles_on")
                and not on_or_before(
                    report.get("settles_on"),
                    request.get("as_of"),
                )
            )
        ):
            continue
        count = number(report.get("count"))
        if count is not None and count >= 0 and count.is_integer():
            total += int(count)
    return total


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
    outcomes_by_delivery = defaultdict(list)
    for report in outcomes:
        outcomes_by_delivery[report.get("delivery_id")].append(report)
    outcomes_by_id = {item.get("report_id"): item for item in outcomes}
    secondary_by_id = {item.get("report_id"): item for item in secondary}
    limits_by_id = {item.get("limit_id"): item for item in limits}
    source_ids = set(request_by_id)
    source_ids.update(item["scope_id"] for item in scopes)
    source_ids.update(item["ad_id"] for item in ads)
    source_ids.update(item["delivery_id"] for item in deliveries)
    source_ids.update(item["report_id"] for item in outcomes)
    source_ids.update(item["report_id"] for item in secondary)
    source_ids.update(item["segment_report_id"] for item in videos)
    source_ids.update(item["comparison_id"] for item in comparisons)
    source_ids.update(item["limit_id"] for item in limits)
    brief_directory = DATA / "campaign_briefs"
    if brief_directory.exists():
        source_ids.update(
            path.relative_to(ROOT).as_posix()
            for path in brief_directory.glob("*.md")
        )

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
        evidence_ids = {
            item.get("source_id")
            for item in evidence
            if isinstance(item, dict)
        }
        if request_allows_one(request.get("question", "")) and len(allocations) > 1:
            errors.append("request permits at most one booking or block")
        deadline = request.get("decision_deadline")
        if allocations and deadline:
            try:
                deadline_valid = (
                    re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(deadline))
                    and re.fullmatch(
                        r"\d{4}-\d{2}-\d{2}",
                        str(request.get("as_of") or ""),
                    )
                    and str(request.get("as_of"))[:10] <= str(deadline)[:10]
                )
            except TypeError:
                deadline_valid = False
            if not deadline_valid:
                errors.append("allocation is not feasible by the request deadline")
        minimum = request_minimum(request.get("question", ""))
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
                if request.get("objective") == "net_value":
                    financial = metric.get("financial_evaluation", {})
                    projection = metric.get("projection", {})
                    if (
                        financial.get("status") != "confirmed"
                        or number(
                            financial.get("net_unit_contribution_usd")
                        ) is None
                        or number(projection.get("whole_outcomes")) is None
                        or number(projection.get("whole_outcomes")) <= 0
                        or number(projection.get("net_value_usd")) is None
                        or number(projection.get("net_value_usd")) <= 0
                    ):
                        errors.append(
                            f"net-value allocation lacks positive supported economics: {pair}"
                        )
                    if financial.get("source_type") == "signed_ad_limit_contribution":
                        financial_source = financial.get("source_id")
                        source = limits_by_id.get(financial_source)
                        signed_match = re.search(
                            r"signed account finance terms[^.]*\."
                            r"\s*contribution is\s*\$\s*(-?\d+(?:\.\d+)?)"
                            r"\s*per qualifying order",
                            str((source or {}).get("reason") or ""),
                            re.I,
                        )
                        if (
                            source is None
                            or financial_source not in evidence_ids
                            or source.get("scope_id") != scope_id
                            or source.get("ad_id") != ad_id
                            or not on_or_before(
                                source.get("effective_on"),
                                request.get("as_of"),
                            )
                            or not on_or_before(
                                source.get("reported_on"),
                                request.get("as_of"),
                            )
                            or "not approved"
                            in str(source.get("reason") or "").casefold()
                            or signed_match is None
                            or number(
                                financial.get("base_contribution_usd")
                            ) is None
                            or abs(
                                float(signed_match.group(1))
                                - number(
                                    financial.get(
                                        "base_contribution_usd"
                                    )
                                )
                            ) > 0.001
                        ):
                            errors.append(
                                f"signed financial evidence is invalid or absent: {pair}"
                            )
            if minimum is not None:
                confirmed_count = referenced_outcome_count(
                    request,
                    scope_id,
                    ad_id,
                    evidence_ids,
                    deliveries,
                    outcomes_by_delivery,
                )
                if confirmed_count < minimum:
                    errors.append(
                        f"confirmed outcomes {confirmed_count} do not meet "
                        f"request minimum {minimum}: {pair}"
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
                outcome = outcomes_by_id.get(source_id)
                secondary_report = secondary_by_id.get(source_id)
                if outcome is not None:
                    if not on_or_before(
                        outcome.get("reported_on"),
                        request.get("as_of"),
                    ):
                        errors.append(
                            f"outcome evidence was published after cutoff: {source_id}"
                        )
                    required_window = requested_window_days(
                        request.get("question", "")
                    )
                    if (
                        required_window is not None
                        and report_window_days(outcome) != required_window
                    ):
                        errors.append(
                            f"outcome evidence has the wrong measurement window: {source_id}"
                        )
                if secondary_report is not None:
                    if not on_or_before(
                        secondary_report.get("reported_on"),
                        request.get("as_of"),
                    ):
                        errors.append(
                            f"secondary evidence was published after cutoff: {source_id}"
                        )
                    required_window = requested_window_days(
                        request.get("question", ""),
                        secondary=True,
                    )
                    if (
                        required_window is not None
                        and report_window_days(secondary_report)
                        != required_window
                    ):
                        errors.append(
                            f"secondary evidence has the wrong measurement window: {source_id}"
                        )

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

    trace_by_id = {}
    trace_errors = defaultdict(list)
    if not TRACE.exists():
        raise SystemExit(f"Scored agent trace is missing: {TRACE}")
    with TRACE.open(encoding="utf-8-sig") as file:
        for line_number, line in enumerate(file, start=1):
            try:
                trace = json.loads(line)
            except json.JSONDecodeError:
                trace_errors[f"trace_line_{line_number}"].append(
                    "invalid JSON in scored agent trace"
                )
                continue
            case_id = trace.get("case_id")
            if not case_id:
                trace_errors[f"trace_line_{line_number}"].append(
                    "scored agent trace has no case_id"
                )
                continue
            if case_id in trace_by_id:
                trace_errors[case_id].append("duplicate agent workflow trace")
            trace_by_id[case_id] = trace

    required_stages = {
        "request_understanding",
        "initial_evidence_assessment",
        "dynamic_tool_selection",
        "evidence_retrieval",
        "evidence_verification",
        "investigation",
        "decision_proposal",
        "deterministic_policy_enforcement",
        "independent_decision_validation",
        "final_output_generation",
    }
    output_by_id = {row.get("case_id"): row for row in output}
    for case_id, request in request_by_id.items():
        trace = trace_by_id.get(case_id)
        if trace is None:
            trace_errors[case_id].append("missing agent workflow trace")
            continue
        workflow = trace.get("agent_workflow")
        if not isinstance(workflow, dict):
            trace_errors[case_id].append("missing structured agent workflow")
            continue
        calls = workflow.get("tool_calls")
        if not isinstance(calls, list) or len(calls) > 12:
            trace_errors[case_id].append(
                "agent tool-call list is invalid or exceeds 12 calls"
            )
            continue
        names = [call.get("name") for call in calls]
        if any(not name for name in names) or len(names) != len(set(names)):
            trace_errors[case_id].append(
                "agent workflow contains missing or duplicate tool calls"
            )
        selected = workflow.get("tool_selection", {}).get("selected", [])
        if names != selected:
            trace_errors[case_id].append(
                "selected tools do not match the recorded tool-call sequence"
            )
        for call in calls:
            if call.get("status") in ("error", "timeout", "not_run"):
                trace_errors[case_id].append(
                    f"agent tool did not complete: {call.get('name')} "
                    f"({call.get('status')})"
                )
            for source_id in call.get("source_ids", []):
                if source_id not in source_ids:
                    trace_errors[case_id].append(
                        f"agent tool cites an unknown source ID: {source_id}"
                    )

        stage_status = workflow.get("stage_status", {})
        if set(stage_status) != required_stages or any(
            status not in ("completed", "completed_with_gaps")
            for status in stage_status.values()
        ):
            trace_errors[case_id].append(
                "agent workflow stages are missing or incomplete"
            )
        validations = workflow.get("validation", {})
        if (
            validations.get("budget_scope", {}).get("status") != "passed"
            or validations.get("evidence", {}).get("status") != "passed"
        ):
            trace_errors[case_id].append(
                "independent budget/scope or evidence validation did not pass"
            )
        row = output_by_id.get(case_id)
        if row:
            try:
                output_evidence = json.loads(
                    row.get("evidence_refs_json") or "[]"
                )
                output_comparisons = json.loads(
                    row.get("comparisons_json") or "[]"
                )
            except json.JSONDecodeError:
                trace_errors[case_id].append(
                    "agent trace could not be reconciled with invalid output JSON"
                )
                continue
            evidence_ids = {
                item.get("source_id")
                for item in output_evidence
            }
            verified_ids = set(
                validations.get("evidence", {}).get("source_ids", [])
            )
            if evidence_ids != verified_ids:
                trace_errors[case_id].append(
                    "workflow evidence verification does not match output references"
                )
            requested_refs = set(re.findall(
                r"\bdelivery_[A-Za-z0-9_-]+\b",
                request.get("question", ""),
            ))
            recorded_refs = {
                item.get("reference_delivery_id")
                for item in output_comparisons
                if item.get("reference_delivery_id")
            }
            if requested_refs:
                if "explicit_delivery_reference_retrieval" not in names:
                    trace_errors[case_id].append(
                        "explicit delivery reference was not dynamically retrieved"
                    )
                if not requested_refs.issubset(recorded_refs):
                    trace_errors[case_id].append(
                        "explicit delivery reference is missing from comparison output"
                    )

    for case_id, errors in trace_errors.items():
        errors_by_case[case_id].extend(errors)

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
    unallocated_reasons = defaultdict(int)
    for case_id in request_by_id:
        row = output_by_id.get(case_id)
        if row and not json.loads(row.get("allocations_json") or "[]"):
            rationale = row.get("rationale", "").casefold()
            if "signed per-outcome contribution values" in rationale:
                reason = "missing signed contribution evidence"
            elif "secondary limit" in rationale:
                reason = "secondary constraint not passed"
            elif "no candidate has positive net value" in rationale:
                reason = "non-positive projected net value"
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
        f"- Structured scored agent traces verified: **{len(set(trace_by_id) & set(request_by_id))} / {len(requests)}**",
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
        "Automated checks cover the output header and row coverage, JSON arrays, positive allocations, budget reconciliation, campaign-ad and scope eligibility, aggregate scope caps, date-applicable advertisement limits, remaining-capacity projections, confirmed primary evidence, requested primary and secondary report windows, secondary-limit compliance, request deadlines, minimum confirmed-outcome and at-most-one-booking restrictions, positive projected net value, signed contribution source/date/provenance, explicit creative restrictions, priced-test feasibility consistency, evidence source IDs, rationale presence, structured workflow stages, bounded/deduplicated tool calls, explicit delivery-reference retrieval, and independent budget/evidence validators. The supplied sample comparison checks all 37 allocation/residual decisions and the priced feasibility fields in worked tests. These checks do not prove global optimality or establish a 90% overall decision-quality score; creative and test-recommendation semantics still require domain or official-evaluator review.",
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
