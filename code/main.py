from __future__ import annotations

import csv
import json
import math
import re
import sqlite3
import sys

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from contextlib import closing
from decimal import Decimal, InvalidOperation, ROUND_FLOOR
from datetime import date
from pathlib import Path
from time import perf_counter

CODE = Path(__file__).resolve().parent
if str(CODE) not in sys.path:
    sys.path.insert(0, str(CODE))

from data_pipeline.eda import request_context as retrieve_materialized_eda

# ============================================================
# PATHS AND CONSTANTS
# ============================================================

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "dataset"
OUTPUT = ROOT / "output.csv"
WAREHOUSE = ROOT / "artifacts" / "campaign_warehouse.sqlite"

TRACE = (
    Path(__file__).resolve().parent
    / "traces"
    / "scored_run.jsonl"
)

COLUMNS = [
    "case_id",
    "allocations_json",
    "unallocated_budget_usd",
    "decision_metrics_json",
    "creative_recommendations_json",
    "comparisons_json",
    "evidence_refs_json",
    "rationale",
]

EXPECTED_CASE_COUNT = 500
MAX_AGENT_TOOL_CALLS = 12
AGENT_TOOL_TIMEOUT_SECONDS = 3.0
AGENT_TOOL_EXECUTOR = ThreadPoolExecutor(
    max_workers=4,
    thread_name_prefix="campaign-evidence",
)

AGENT_STAGES = [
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
]


# ============================================================
# GENERAL HELPERS
# ============================================================

def n(value):
    """Convert a value to a finite float, or return None."""

    try:
        if value is None or value == "":
            return None

        result = float(value)

        if not math.isfinite(result):
            return None

        return result

    except (TypeError, ValueError):
        return None


def j(value):
    """Convert an object into compact, valid JSON."""

    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )


def m(value):
    """Round monetary/numeric output to two decimal places."""

    if value is None:
        return None

    return round(float(value), 2)


def date_ok(value, cutoff):
    """Check whether a date is on or before the evidence cutoff."""

    if not value or not cutoff:
        return False

    return str(value)[:10] <= str(cutoff)[:10]


def rate(numerator, denominator):
    """Calculate a percentage rate."""

    if numerator is None or denominator is None:
        return None

    if denominator <= 0:
        return None

    return 100.0 * numerator / denominator


def compare(value, operator, limit):
    """Evaluate a secondary-metric constraint."""

    if value is None or limit is None:
        return None

    operations = {
        "<=": lambda: value <= limit,
        ">=": lambda: value >= limit,
        "<": lambda: value < limit,
        ">": lambda: value > limit,
        "=": lambda: value == limit,
        "==": lambda: value == limit,
    }

    operation = operations.get(operator)

    if operation is None:
        return None

    return operation()


def eligible_scope(value):
    """Handle SQLite integer and CSV-style eligibility values."""

    return n(value) == 1


def safe_sum(values):
    """Sum numeric values while ignoring None."""

    return sum(value for value in values if value is not None)


def decimal_value(value):
    """Convert finite numeric input to Decimal without binary rounding."""

    if value is None or value == "":
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return result if result.is_finite() else None


def _named_window_days(value):
    text = str(value or "").casefold()
    match = re.search(
        r"\b(\d+|one|two|three|four|five|six|seven|eight|nine|ten|"
        r"eleven|twelve|fourteen|thirty)[ -]?day\b",
        text,
    )
    if not match:
        return None
    names = {
        "one": 1, "two": 2, "three": 3, "four": 4,
        "five": 5, "six": 6, "seven": 7, "eight": 8,
        "nine": 9, "ten": 10, "eleven": 11, "twelve": 12,
        "fourteen": 14, "thirty": 30,
    }
    token = match.group(1)
    return int(token) if token.isdigit() else names.get(token)


def _requested_window_days(request, *, secondary=False):
    question = request.get("question", "")
    if secondary:
        metric = str(request.get("secondary_metric") or "").replace("_", " ")
        metric_match = re.search(re.escape(metric), question, re.IGNORECASE)
        if metric_match:
            start = max(0, metric_match.start() - 90)
            end = min(len(question), metric_match.end() + 120)
            window = _named_window_days(question[start:end])
            if window is not None:
                return window
        secondary_terms = (
            "return", "rejection", "substitution", "uninstall",
            "failure", "no-show", "cancellation", "refund",
        )
        for sentence in re.split(r"(?<=[.!?])\s+", question):
            if any(term in sentence.casefold() for term in secondary_terms):
                window = _named_window_days(sentence)
                if window is not None:
                    return window
        return None

    if re.search(r"\b(?:signed|latest|authoritative)\b", question, re.I):
        for sentence in re.split(r"(?<=[.!?])\s+", question):
            if re.search(r"\b(?:reconciliation|measurement window|outcome window)\b", sentence, re.I):
                window = _named_window_days(sentence)
                if window is not None:
                    return window
    return None


def _report_window_days(report):
    value = n(report.get("window_days"))
    if value is not None:
        return int(value)
    return _named_window_days(
        " ".join(
            str(report.get(field) or "")
            for field in (
                "measurement_definition",
                "report_type",
                "definition",
            )
        )
    )


def _report_is_nonconfirming(report):
    status = str(
        report.get("status")
        or report.get("confirmation_status")
        or ""
    ).casefold()
    if status in {"pending", "provisional", "unconfirmed", "operational"}:
        return True
    definition = " ".join(
        str(report.get(field) or "")
        for field in (
            "measurement_definition",
            "report_type",
            "definition",
            "authority",
        )
    ).casefold()
    return bool(re.search(
        r"\b(?:operational|dashboard|pending|provisional|unconfirmed|"
        r"unsettled|not final|estimate|forecast|model checks)\b",
        definition,
    ))


def _report_authority(report):
    explicit = str(
        report.get("evidence_authority")
        or report.get("authority")
        or report.get("report_type")
        or ""
    ).casefold()
    definition = str(
        report.get("measurement_definition")
        or report.get("definition")
        or ""
    ).casefold()
    combined = f"{explicit} {definition}"
    if _report_is_nonconfirming(report):
        return 0
    if (
        report.get("signed") in (1, True, "1", "true", "yes")
        or re.search(r"\b(?:signed|reconciliation|reconciled|audited)\b", combined)
    ):
        return 3
    if re.search(r"\b(?:final|settled|confirmed|verified)\b", combined):
        return 2
    return 1


# ============================================================
# SQLITE DATA LOADING
# ============================================================

def rows(database, table):
    """Read a SQLite table into a list of dictionaries."""

    if not database.exists():
        return []

    with closing(sqlite3.connect(database)) as connection:

        column_info = connection.execute(
            f'PRAGMA table_info("{table}")'
        ).fetchall()

        columns = [item[1] for item in column_info]

        if not columns:
            return []

        result = connection.execute(
            f'SELECT * FROM "{table}"'
        ).fetchall()

        return [
            dict(zip(columns, row))
            for row in result
        ]


def load():
    """Load requests and all supporting campaign databases."""

    request_file = DATA / "marketing_requests.csv"

    if not request_file.exists():
        raise FileNotFoundError(
            f"Marketing request file not found: {request_file}"
        )

    with request_file.open(
        encoding="utf-8-sig",
        newline="",
    ) as file:

        requests = list(csv.DictReader(file))

    if not requests:
        raise RuntimeError("No marketing requests were found.")

    ads = rows(DATA / "ads.sqlite", "ads")

    scopes = rows(
        DATA / "case_scopes.sqlite",
        "case_scopes",
    )

    deliveries = rows(
        DATA / "delivery_report.sqlite",
        "delivery_report",
    )

    outcomes = rows(
        DATA / "outcome_reports.sqlite",
        "outcome_reports",
    )

    secondary = rows(
        DATA / "secondary_reports.sqlite",
        "secondary_reports",
    )

    tests = rows(
        DATA / "ab_tests.sqlite",
        "ab_tests",
    )

    videos = rows(
        DATA / "video_segment_metrics.sqlite",
        "video_segment_metrics",
    )

    limits = rows(
        DATA / "ad_limits.sqlite",
        "ad_limits",
    )

    briefs_by_campaign = {}
    brief_directory = DATA / "campaign_briefs"
    if brief_directory.exists():
        for path in sorted(brief_directory.glob("*.md")):
            content = path.read_text(encoding="utf-8-sig")
            match = re.search(
                r"\*\*Campaign ID\*\*\s+`([^`]+)`",
                content,
            )
            if not match:
                raise RuntimeError(
                    f"Campaign brief has no campaign ID: {path}"
                )
            campaign_id = match.group(1)
            if campaign_id in briefs_by_campaign:
                raise RuntimeError(
                    f"Multiple campaign briefs found for {campaign_id}."
                )
            briefs_by_campaign[campaign_id] = {
                "campaign_id": campaign_id,
                "source_id": path.relative_to(ROOT).as_posix(),
                "content": content,
            }

    data = {
        "ads": {
            item["ad_id"]: item
            for item in ads
        },

        "briefs_by_campaign": briefs_by_campaign,

        "scopes_by_case": defaultdict(list),
        "scopes_by_id": {
            item["scope_id"]: item
            for item in scopes
        },

        "deliveries_by_scope": defaultdict(list),
        "deliveries_by_id": {
            item["delivery_id"]: item
            for item in deliveries
        },

        "outcomes_by_delivery": defaultdict(list),

        "secondary_by_delivery": defaultdict(list),

        "tests_by_delivery": defaultdict(list),

        "videos_by_delivery": defaultdict(list),

        "limits": limits,
        "limits_by_pair": defaultdict(list),
        "visual_tone_by_media": {},
    }

    for item in scopes:
        data["scopes_by_case"][item["case_id"]].append(item)

    for item in deliveries:
        data["deliveries_by_scope"][item["scope_id"]].append(item)

    for item in outcomes:
        data["outcomes_by_delivery"][item["delivery_id"]].append(item)

    for item in secondary:
        data["secondary_by_delivery"][item["delivery_id"]].append(item)

    for item in tests:
        data["tests_by_delivery"][item["delivery_id"]].append(item)

    for item in videos:
        data["videos_by_delivery"][item["delivery_id"]].append(item)

    for item in limits:
        data["limits_by_pair"][
            (item["scope_id"], item["ad_id"])
        ].append(item)

    data["source_ids"] = {
        request["case_id"]
        for request in requests
    }
    data["source_ids"].update(
        scope["scope_id"]
        for scope in scopes
    )
    data["source_ids"].update(
        ad["ad_id"]
        for ad in ads
    )
    data["source_ids"].update(
        delivery["delivery_id"]
        for delivery in deliveries
    )
    data["source_ids"].update(
        report["report_id"]
        for report in outcomes
    )
    data["source_ids"].update(
        report["report_id"]
        for report in secondary
    )
    data["source_ids"].update(
        report["comparison_id"]
        for report in tests
    )
    data["source_ids"].update(
        report["segment_report_id"]
        for report in videos
    )
    data["source_ids"].update(
        limit["limit_id"]
        for limit in limits
    )
    data["source_ids"].update(
        brief["source_id"]
        for brief in briefs_by_campaign.values()
    )

    return requests, data


# ============================================================
# REPORT SELECTION
# ============================================================

def latest(reports, cutoff, required_window_days=None):
    """Choose the best cutoff-valid report, preferring authoritative evidence."""

    eligible = [
        report
        for report in reports
        if (
            date_ok(report.get("reported_on"), cutoff)
            and (
                required_window_days is None
                or _report_window_days(report) == required_window_days
            )
        )
    ]
    if not eligible:
        return None

    settled = [
        report
        for report in eligible
        if (
            not _report_is_nonconfirming(report)
            and (
                not report.get("settles_on")
                or date_ok(report.get("settles_on"), cutoff)
            )
            and (
                "count" not in report
                or (
                    n(report.get("count")) is not None
                    and n(report.get("count")) >= 0
                )
            )
            and (
                "numerator" not in report
                or (
                    n(report.get("numerator")) is not None
                    and n(report.get("numerator")) >= 0
                    and n(report.get("denominator")) is not None
                    and n(report.get("denominator")) > 0
                )
            )
        )
    ]
    pool = settled or eligible

    return max(
        pool,
        key=lambda report: (
            _report_authority(report),
            report.get("reported_on") or "",
            report.get("report_id") or "",
        ),
        default=None,
    )


def applicable_ad_limit(scope_id, ad_id, cutoff, data):
    """Return the latest limit effective and reported by the cutoff."""

    applicable = [
        limit
        for limit in data.get("limits_by_pair", {}).get(
            (scope_id, ad_id),
            [],
        )
        if (
            date_ok(limit.get("effective_on"), cutoff)
            and date_ok(limit.get("reported_on"), cutoff)
        )
    ]

    return max(
        applicable,
        key=lambda limit: (
            limit.get("effective_on") or "",
            limit.get("reported_on") or "",
            limit.get("limit_id") or "",
        ),
        default=None,
    )


def visual_tone(ad, data):
    """Classify a product image's dominant foreground tone."""

    media_path = ad.get("media_path")
    if not media_path:
        raise RuntimeError(
            f"Missing media path for visually constrained ad {ad.get('ad_id')}."
        )

    cache = data.setdefault("visual_tone_by_media", {})
    if media_path in cache:
        return cache[media_path]

    try:
        from PIL import Image
    except ImportError as error:
        raise RuntimeError(
            "Pillow is required to verify image-based ad limits. "
            "Install code/requirements.txt before running the engine."
        ) from error

    image_path = DATA / media_path
    with Image.open(image_path) as source:
        image = source.convert("RGB").resize((96, 96))
        foreground_luminance = []
        for y in range(image.height):
            for x in range(image.width):
                red, green, blue = image.getpixel((x, y))
                if min(red, green, blue) < 245:
                    foreground_luminance.append(
                        (299 * red + 587 * green + 114 * blue) // 1000
                    )

    if not foreground_luminance:
        tone = "uncertain"
    else:
        sample_count = len(foreground_luminance)
        dark_fraction = sum(
            value < 100 for value in foreground_luminance
        ) / sample_count
        light_fraction = sum(
            value >= 200 for value in foreground_luminance
        ) / sample_count
        if dark_fraction >= 0.65:
            tone = "dark"
        elif dark_fraction < 0.30 and light_fraction >= 0.45:
            tone = "light"
        else:
            tone = "uncertain"

    cache[media_path] = tone
    return tone


def creative_compatibility(ad, limit, data):
    """Check explicit product-color requirements in an active ad limit."""

    reason = (limit or {}).get("reason", "").casefold()
    if "all-black shoe" in reason or "black sku" in reason:
        required_tone = "dark"
    elif "white sku" in reason or "light upper" in reason:
        required_tone = "light"
    else:
        return {
            "compatible": True,
            "status": "unrestricted",
            "required_tone": None,
            "observed_tone": None,
        }

    observed_tone = visual_tone(ad, data)
    compatible = observed_tone == required_tone
    return {
        "compatible": compatible,
        "status": "confirmed" if compatible else "rejected",
        "required_tone": required_tone,
        "observed_tone": observed_tone,
    }


# ============================================================
# PRIMARY OUTCOME REPORTS
# ============================================================

def primary_report(
    delivery_id,
    event,
    cutoff,
    data,
    required_window_days=None,
):

    reports = [
        report
        for report in data["outcomes_by_delivery"].get(
            delivery_id,
            [],
        )
        if (
            report.get("event") == event
            and report.get("stage") == "outcome"
        )
    ]

    report = latest(reports, cutoff, required_window_days)

    if report is None:
        return {
            "value": None,
            "status": "unavailable",
            "report": None,
            "authority": None,
            "required_window_days": required_window_days,
        }

    count = n(report.get("count"))

    if _report_is_nonconfirming(report) or count is None or count < 0:
        return {
            "value": None,
            "status": "pending",
            "report": report,
            "authority": _report_authority(report),
            "required_window_days": required_window_days,
        }

    settles_on = report.get("settles_on")

    if settles_on and not date_ok(settles_on, cutoff):
        return {
            "value": None,
            "reported_value": count,
            "status": "pending",
            "report": report,
            "authority": _report_authority(report),
            "required_window_days": required_window_days,
        }

    return {
        "value": count,
        "status": "confirmed",
        "report": report,
        "authority": _report_authority(report),
        "required_window_days": required_window_days,
    }


# ============================================================
# SECONDARY METRIC REPORTS
# ============================================================

def secondary_report(
    delivery_id,
    metric,
    cutoff,
    data,
    required_window_days=None,
):

    reports = [
        report
        for report in data["secondary_by_delivery"].get(
            delivery_id,
            [],
        )
        if report.get("metric") == metric
    ]

    report = latest(reports, cutoff, required_window_days)

    if report is None:
        return {
            "numerator": None,
            "denominator": None,
            "value": None,
            "status": "unavailable",
            "report": None,
            "required_window_days": required_window_days,
        }

    numerator = n(report.get("numerator"))
    denominator = n(report.get("denominator"))

    if (
        numerator is None
        or denominator is None
        or numerator < 0
        or denominator <= 0
    ):
        return {
            "numerator": numerator,
            "denominator": denominator,
            "value": None,
            "status": "pending",
            "report": report,
            "required_window_days": required_window_days,
        }

    value = rate(numerator, denominator)

    settles_on = report.get("settles_on")

    if settles_on and not date_ok(settles_on, cutoff):
        return {
            "numerator": numerator,
            "denominator": denominator,
            "value": value,
            "status": "pending",
            "report": report,
            "required_window_days": required_window_days,
        }

    return {
        "numerator": numerator,
        "denominator": denominator,
        "value": value,
        "status": "confirmed",
        "report": report,
        "window_days": _report_window_days(report),
        "required_window_days": required_window_days,
    }


# ============================================================
# CONTRIBUTION / NET VALUE
# ============================================================

_SIGNED = re.compile(
    r"\$\s*(-?\d+(?:\.\d+)?)"
    r"\s*(?:per\s+qualifying\s+unit)?"
    r"\s*(?:for|to)\s+(ad_[A-Za-z0-9_-]+)",
    re.IGNORECASE,
)


_LIMIT_SIGNED_CONTRIBUTION = re.compile(
    r"signed account finance terms[^.]*\."
    r"\s*contribution is\s*\$\s*(-?\d+(?:\.\d+)?)\s*per qualifying order",
    re.IGNORECASE,
)


def signed_limit_contribution_record(scope_id, ad_id, cutoff, data):
    """Return signed, approved financial evidence available and effective by cutoff."""

    candidates = [
        limit
        for limit in data.get("limits_by_pair", {}).get(
            (scope_id, ad_id),
            [],
        )
        if (
            date_ok(limit.get("effective_on"), cutoff)
            and date_ok(limit.get("reported_on"), cutoff)
        )
    ]
    signed = []
    for limit in candidates:
        reason = limit.get("reason") or ""
        if "not approved" in reason.casefold():
            continue
        match = _LIMIT_SIGNED_CONTRIBUTION.search(reason)
        if match:
            signed.append({
                "value": float(match.group(1)),
                "record": limit,
            })
    return max(
        signed,
        key=lambda item: (
            item["record"].get("effective_on") or "",
            item["record"].get("reported_on") or "",
            item["record"].get("limit_id") or "",
        ),
        default=None,
    )


def signed_limit_contribution(scope_id, ad_id, cutoff, data):
    evidence = signed_limit_contribution_record(
        scope_id,
        ad_id,
        cutoff,
        data,
    )
    return evidence["value"] if evidence else None


def incentive_cost_details(request):
    raw = request.get("incentive_cost_usd")
    value = n(raw)
    if raw not in (None, ""):
        if value is not None and value >= 0:
            return {
                "value": value,
                "status": "known_zero" if value == 0 else "known",
                "source_id": request.get("case_id"),
            }
        return {
            "value": None,
            "status": "invalid",
            "source_id": request.get("case_id"),
        }

    question = request.get("question", "")
    explicit_zero = re.search(
        r"\b(?:no|zero)\s+(?:additional\s+)?"
        r"(?:per[- ]order\s+)?incentive\b|"
        r"\bincentive(?:\s+cost)?\s+(?:is|of)\s+\$?0(?:\.00)?\b",
        question,
        re.IGNORECASE,
    )
    if explicit_zero:
        return {
            "value": 0.0,
            "status": "known_zero",
            "source_id": request.get("case_id"),
        }
    if re.search(
        r"\bbefore (?:the )?(?:per[- ]order )?incentives?\b",
        question,
        re.I,
    ):
        return {
            "value": None,
            "status": "unknown",
            "source_id": None,
        }
    return {
        "value": 0.0,
        "status": "unspecified_no_cost_indicated",
        "source_id": None,
    }


def contribution_details(request, ad_id, item=None):
    """Resolve contribution and per-outcome cost without assuming missing costs are zero."""

    base_value = None
    source_id = None
    source_type = None
    for amount, candidate_ad_id in _SIGNED.findall(
        request.get("question", "")
    ):
        if candidate_ad_id == ad_id:
            base_value = float(amount)
            source_id = request.get("case_id")
            source_type = "request_signed_contribution"
            break

    if base_value is None:
        outcome_value = n(request.get("outcome_value_usd"))
        if outcome_value is not None:
            base_value = outcome_value
            source_id = request.get("case_id")
            source_type = "request_outcome_value"

    signed_evidence = (item or {}).get(
        "signed_limit_contribution_evidence"
    )
    if base_value is None and signed_evidence:
        base_value = signed_evidence["value"]
        record = signed_evidence["record"]
        source_id = record.get("limit_id")
        source_type = "signed_ad_limit_contribution"

    incentive = incentive_cost_details(request)
    if (
        incentive["status"] == "unspecified_no_cost_indicated"
        and signed_evidence
        and re.search(
            r"\bbefore (?:the )?(?:per[- ]order )?incentive\b",
            str(signed_evidence["record"].get("reason") or ""),
            re.IGNORECASE,
        )
    ):
        incentive = {
            "value": None,
            "status": "unknown",
            "source_id": None,
        }
    if base_value is None:
        status = "missing_contribution"
    elif incentive["value"] is None:
        status = (
            "unknown_incentive_cost"
            if incentive["status"] == "unknown"
            else "invalid_incentive_cost"
        )
    else:
        status = "confirmed"

    record = (
        signed_evidence["record"]
        if signed_evidence
        and source_type == "signed_ad_limit_contribution"
        else {}
    )
    return {
        "base_contribution_usd": base_value,
        "incentive_cost_usd": incentive["value"],
        "incentive_cost_status": incentive["status"],
        "net_unit_contribution_usd": (
            base_value - incentive["value"]
            if base_value is not None and incentive["value"] is not None
            else None
        ),
        "status": status,
        "source_id": source_id,
        "source_type": source_type,
        "effective_on": record.get("effective_on"),
        "reported_on": record.get("reported_on"),
    }


def contribution(request, ad_id, item=None):
    """Return supported net per-outcome contribution, or None if incomplete."""

    return contribution_details(request, ad_id, item)[
        "net_unit_contribution_usd"
    ]


def contribution_with_limit_evidence(request, ad_id, item):
    return contribution(request, ad_id, item)


# ============================================================
# CANDIDATE COLLECTION
# ============================================================

def collect(request, data, scope_records=None):

    candidates = []

    cutoff = request["as_of"]
    event = request["success_event"]
    metric = request.get("secondary_metric")

    campaign_id = request["campaign_id"]
    limit_cache = {}
    signed_contribution_cache = {}
    primary_window_days = _requested_window_days(request)
    secondary_window_days = _requested_window_days(
        request,
        secondary=True,
    )

    scopes = (
        scope_records
        if scope_records is not None
        else data["scopes_by_case"].get(request["case_id"], [])
    )

    for scope in scopes:

        if not eligible_scope(scope.get("eligible")):
            continue

        scope_id = scope["scope_id"]

        deliveries = data["deliveries_by_scope"].get(
            scope_id,
            [],
        )

        for delivery in deliveries:

            if not date_ok(
                delivery.get("delivery_date"),
                cutoff,
            ):
                continue

            ad = data["ads"].get(
                delivery.get("ad_id")
            )

            if ad is None:
                continue

            # Only campaign-owned ads are eligible.
            if ad.get("ad_source") != "campaign":
                continue

            if ad.get("campaign_id") != campaign_id:
                continue

            spend = n(delivery.get("spend_usd"))

            if spend is None or spend < 0:
                continue

            limit_key = (scope_id, ad["ad_id"])
            if limit_key not in limit_cache:
                limit_cache[limit_key] = applicable_ad_limit(
                    scope_id,
                    ad["ad_id"],
                    cutoff,
                    data,
                )
            if limit_key not in signed_contribution_cache:
                signed_contribution_cache[limit_key] = (
                    signed_limit_contribution_record(
                        scope_id,
                        ad["ad_id"],
                        cutoff,
                        data,
                    )
                )

            compatibility = creative_compatibility(
                ad,
                limit_cache[limit_key],
                data,
            )

            delivery_id = delivery["delivery_id"]

            primary = primary_report(
                delivery_id,
                event,
                cutoff,
                data,
                primary_window_days,
            )

            if metric:
                secondary = secondary_report(
                    delivery_id,
                    metric,
                    cutoff,
                    data,
                    secondary_window_days,
                )
            else:
                secondary = {
                    "value": None,
                    "status": "unavailable",
                    "report": None,
                    "numerator": None,
                    "denominator": None,
                }

            candidates.append({
                "ad_id": ad["ad_id"],
                "scope": scope,
                "scope_id": scope_id,
                "delivery": delivery,
                "delivery_id": delivery_id,
                "ad": ad,
                "ad_limit": limit_cache[limit_key],
                "signed_limit_contribution_evidence": (
                    signed_contribution_cache[limit_key]
                ),
                "creative_compatibility": compatibility,
                "spend": spend,
                "primary": primary,
                "secondary": secondary,
            })

    return candidates


# ============================================================
# AGGREGATION
# ============================================================

def aggregate(candidates, request):

    groups = defaultdict(list)

    for candidate in candidates:

        key = (
            candidate["ad_id"],
            candidate["scope_id"],
        )

        groups[key].append(candidate)

    result = []

    for (ad_id, scope_id), items in groups.items():

        spend = safe_sum([
            item["spend"]
            for item in items
        ])

        confirmed_primary = [
            item
            for item in items
            if (
                item["primary"]["status"] == "confirmed"
                and item["primary"]["value"] is not None
            )
        ]

        primary_values = [
            item["primary"]["value"]
            for item in confirmed_primary
        ]

        outcomes = (
            sum(primary_values)
            if primary_values
            else None
        )

        primary_incomplete = any(
            item["primary"]["status"] != "confirmed"
            for item in items
        )

        if outcomes is not None and primary_incomplete:
            primary_status = "partial_window"

        elif outcomes is not None:
            primary_status = "confirmed"

        elif any(
            item["primary"]["status"] == "pending"
            for item in items
        ):
            primary_status = "pending"

        else:
            primary_status = "unavailable"

        cost = (
            spend / outcomes
            if outcomes is not None and outcomes > 0
            else None
        )

        confirmed_secondary = [
            item
            for item in items
            if item["secondary"]["status"] == "confirmed"
        ]

        secondary_numerator = safe_sum([
            item["secondary"]["numerator"]
            for item in confirmed_secondary
        ])

        secondary_denominator = safe_sum([
            item["secondary"]["denominator"]
            for item in confirmed_secondary
        ])

        secondary_value = rate(
            secondary_numerator,
            secondary_denominator,
        )

        secondary_incomplete = any(
            item["secondary"]["status"] != "confirmed"
            for item in items
        )

        if not request.get("secondary_metric"):

            secondary_status = "unavailable"
            secondary_pass = None

        elif not confirmed_secondary:

            if any(
                item["secondary"]["status"] == "pending"
                for item in items
            ):
                secondary_status = "pending"
            else:
                secondary_status = "unavailable"

            secondary_pass = None

        elif secondary_incomplete:

            secondary_status = "partial_window"
            secondary_pass = None

        else:

            secondary_status = "confirmed"

            secondary_pass = compare(
                secondary_value,
                request.get("secondary_operator"),
                n(request.get("secondary_limit_pct")),
            )

        result.append({
            "ad_id": ad_id,
            "scope_id": scope_id,
            "scope": items[0]["scope"],
            "ad": items[0]["ad"],
            "ad_limit": items[0].get("ad_limit"),
            "signed_limit_contribution_evidence": items[0].get(
                "signed_limit_contribution_evidence"
            ),
            "creative_compatibility": items[0].get(
                "creative_compatibility",
                {"compatible": True, "status": "unrestricted"},
            ),
            "spend": spend,
            "outcomes": outcomes,
            "primary_status": primary_status,
            "cost": cost,
            "secondary_value": secondary_value,
            "secondary_status": secondary_status,
            "secondary_pass": secondary_pass,
            "records": items,
        })

    return result


# ============================================================
# DECISION METRICS
# ============================================================

def metric_objects(request, aggregates):

    result = []

    objective = request["objective"]

    limit = n(
        request.get("secondary_limit_pct")
    )

    units = {
        "cost_per_outcome": "USD",
        "max_confirmed_outcomes": "outcomes",
        "net_value": "USD",
    }

    for item in aggregates:

        value = None
        financial = contribution_details(
            request,
            item["ad_id"],
            item,
        )
        maximum_spend = _candidate_spend_room(
            item,
            decimal_value(request.get("budget_usd")) or Decimal("0"),
        )
        projection = _candidate_projection(
            item,
            request,
            maximum_spend,
        )

        if objective == "cost_per_outcome":

            value = item["cost"]

        elif objective == "max_confirmed_outcomes":

            value = item["outcomes"]

        elif objective == "net_value":

            unit_value = contribution(
                request,
                item["ad_id"],
                item,
            )

            if (
                item["outcomes"] is not None
                and unit_value is not None
            ):
                value = (
                    item["outcomes"] * unit_value
                    - item["spend"]
                )

        if value is not None:

            primary_status = item["primary_status"]

        elif item["primary_status"] in (
            "pending",
            "partial_window",
        ):

            primary_status = item["primary_status"]

        else:

            primary_status = "unavailable"

        secondary = {
            "name": request.get("secondary_metric"),

            "value": (
                round(item["secondary_value"], 4)
                if item["secondary_value"] is not None
                else None
            ),

            "unit": "percent",

            "status": item["secondary_status"],

            "operator": request.get("secondary_operator"),

            "limit": limit,

            "meets_limit": item["secondary_pass"],
        }

        result.append({
            "ad_variant_id": item["ad_id"],

            "scope": {
                "scope_id": item["scope_id"],
            },

            "primary": {
                "name": objective,
                "value": m(value),
                "unit": units.get(objective),
                "status": primary_status,
            },

            "secondary": secondary,

            "creative_eligibility": item.get(
                "creative_compatibility",
                {"status": "unrestricted", "compatible": True},
            ),
            "financial_evaluation": financial,
            "projection": {
                "budget_ceiling_usd": float(maximum_spend),
                "whole_outcomes": projection[
                    "projected_whole_outcomes"
                ],
                "net_value_usd": projection[
                    "projected_net_value_usd"
                ],
            },
        })

    return result


# ============================================================
# ALLOCATION
# ============================================================

def request_constraints(request):
    question = request.get("question", "")
    minimum_match = re.search(
        r"\b(?:require(?:s|d)?\s+)?(?:at least|minimum of)\s+"
        r"(\d+)\s+confirmed\s+(?:qualifying\s+)?outcomes?\b",
        question,
        re.IGNORECASE,
    )
    one_alternative = bool(
        re.search(
            r"\b(?:at most|only|just)\s+one\b.{0,100}"
            r"\b(?:block|booking|placement|reservation|slot)\b",
            question,
            re.IGNORECASE,
        )
        or re.search(
            r"\b(?:run|take|book|reserve|buy|choose|select|commit|"
            r"has|have)\b.{0,50}\b(?:only\s+|just\s+)?one"
            r"(?:\s+more)?\b.{0,90}"
            r"\b(?:block|booking|placement|reservation|slot)\b",
            question,
            re.IGNORECASE,
        )
    )
    deadline = request.get("decision_deadline")
    as_of = request.get("as_of")
    deadline_status = "not_provided"
    if deadline:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(deadline)):
            deadline_status = "invalid"
        else:
            try:
                deadline_date = date.fromisoformat(str(deadline))
                as_of_date = date.fromisoformat(str(as_of))
            except (TypeError, ValueError):
                deadline_status = "invalid"
            else:
                deadline_status = (
                    "feasible"
                    if as_of_date <= deadline_date
                    else "expired_or_unknown_cutoff"
                )
    return {
        "minimum_confirmed_outcomes": (
            int(minimum_match.group(1))
            if minimum_match
            else None
        ),
        "maximum_allocations": 1 if one_alternative else None,
        "decision_deadline": deadline,
        "deadline_status": deadline_status,
        "primary_window_days": _requested_window_days(request),
        "secondary_window_days": _requested_window_days(
            request,
            secondary=True,
        ),
    }


def projected_whole_outcomes(item, amount):
    spend = decimal_value(item.get("spend"))
    outcomes = decimal_value(item.get("outcomes"))
    allocated = decimal_value(amount)
    if (
        spend is None
        or outcomes is None
        or allocated is None
        or spend <= 0
        or outcomes < 0
        or allocated < 0
    ):
        return None
    return int(
        (outcomes * allocated / spend).to_integral_value(
            rounding=ROUND_FLOOR
        )
    )


def _candidate_spend_room(item, budget, scope_spent=0):
    room = decimal_value(budget)
    scope_spent_value = decimal_value(scope_spent) or Decimal("0")
    if room is None or room <= 0:
        return Decimal("0")
    scope_cap = decimal_value(item["scope"].get("max_spend_usd"))
    if scope_cap is not None:
        room = min(room, max(Decimal("0"), scope_cap - scope_spent_value))
    ad_limit = item.get("ad_limit") or {}
    ad_cap = decimal_value(ad_limit.get("max_spend_usd"))
    if ad_cap is not None:
        room = min(room, max(Decimal("0"), ad_cap))
    capacity = decimal_value(ad_limit.get("remaining_capacity"))
    spend = decimal_value(item.get("spend"))
    outcomes = decimal_value(item.get("outcomes"))
    if capacity is not None:
        if spend is None or outcomes is None or outcomes <= 0:
            return Decimal("0")
        room = min(
            room,
            max(Decimal("0"), capacity * spend / outcomes),
        )
    return room.quantize(Decimal("0.01"), rounding=ROUND_FLOOR)


def _candidate_projection(item, request, amount):
    projected = projected_whole_outcomes(item, amount)
    financial = contribution_details(
        request,
        item["ad_id"],
        item,
    )
    amount_decimal = decimal_value(amount)
    unit_value = decimal_value(
        financial["net_unit_contribution_usd"]
    )
    projected_net = None
    if (
        projected is not None
        and amount_decimal is not None
        and unit_value is not None
    ):
        projected_net = (
            Decimal(projected) * unit_value - amount_decimal
        )
    return {
        "allocation_usd": (
            float(amount_decimal) if amount_decimal is not None else None
        ),
        "projected_whole_outcomes": projected,
        "financial": financial,
        "projected_net_value_usd": (
            float(projected_net) if projected_net is not None else None
        ),
    }


def _candidate_has_positive_projected_net_value(item, request):
    spend = _candidate_spend_room(
        item,
        decimal_value(request.get("budget_usd")) or Decimal("0"),
    )
    projection = _candidate_projection(item, request, spend)
    return (
        projection["projected_net_value_usd"] is not None
        and projection["projected_net_value_usd"] > 0
    )


def evaluate_candidates(request, aggregates):
    constraints = request_constraints(request)
    budget = decimal_value(request.get("budget_usd")) or Decimal("0")
    evaluations = []
    for item in aggregates:
        maximum_spend = _candidate_spend_room(item, budget)
        projection = _candidate_projection(
            item,
            request,
            maximum_spend,
        )
        reasons = []
        if constraints["deadline_status"] in (
            "invalid",
            "expired_or_unknown_cutoff",
        ):
            reasons.append("decision deadline is not feasible")
        if item["primary_status"] != "confirmed":
            reasons.append("primary outcome evidence is not confirmed")
        if item.get("outcomes") is None or item["outcomes"] <= 0:
            reasons.append("no positive confirmed historical outcomes")
        if item.get("creative_compatibility", {}).get(
            "compatible"
        ) is False:
            reasons.append("creative violates an active restriction")
        if request.get("secondary_metric") and (
            item["secondary_status"] != "confirmed"
            or item["secondary_pass"] is not True
        ):
            reasons.append("secondary evidence is missing or fails its limit")
        minimum = constraints["minimum_confirmed_outcomes"]
        if minimum is not None and (
            item.get("outcomes") is None or item["outcomes"] < minimum
        ):
            reasons.append(
                f"confirmed outcomes below request minimum ({minimum})"
            )
        if maximum_spend <= 0:
            reasons.append("no positive spend remains under applicable caps")
        if projection["projected_whole_outcomes"] is None or (
            projection["projected_whole_outcomes"] <= 0
        ):
            reasons.append("allocation projects zero whole outcomes")
        if request.get("objective") == "net_value":
            if projection["financial"]["status"] != "confirmed":
                reasons.append(
                    "contribution or incentive cost is unsupported"
                )
            elif (
                projection["projected_net_value_usd"] is None
                or projection["projected_net_value_usd"] <= 0
            ):
                reasons.append("projected net value is not positive")
        evaluations.append({
            "ad_id": item["ad_id"],
            "scope_id": item["scope_id"],
            "confirmed_historical_outcomes": item.get("outcomes"),
            "historical_spend_usd": item.get("spend"),
            "primary_status": item.get("primary_status"),
            "secondary_status": item.get("secondary_status"),
            "secondary_pass": item.get("secondary_pass"),
            "eligible_for_allocation": not reasons,
            "rejection_reasons": reasons,
            "maximum_feasible_spend_usd": float(maximum_spend),
            **projection,
        })
    return evaluations


def alloc(request, aggregates):
    """Rank suitable candidates and allocate the available budget."""

    budget = n(request.get("budget_usd"))

    if budget is None or budget <= 0:
        return [], m(max(0, budget or 0))

    objective = request["objective"]
    constraints = request_constraints(request)
    if constraints["deadline_status"] in (
        "invalid",
        "expired_or_unknown_cutoff",
    ):
        return [], m(budget)
    evaluations = {
        (item["scope_id"], item["ad_id"]): item
        for item in evaluate_candidates(request, aggregates)
    }
    budget_decimal = decimal_value(budget)
    ranked = []

    for item in aggregates:
        evaluation = evaluations[(item["scope_id"], item["ad_id"])]
        if not evaluation["eligible_for_allocation"]:
            continue

        outcomes = item["outcomes"]
        spend = item["spend"]
        if spend <= 0:
            continue

        outcome_rate = outcomes / spend
        maximum_spend = Decimal(str(
            evaluation["maximum_feasible_spend_usd"]
        ))

        if objective == "cost_per_outcome":
            cost = item["cost"]
            if cost is None or cost <= 0:
                continue
            score = cost
            key = (
                score,
                item["ad_id"],
                item["scope_id"],
            )
        elif objective == "max_confirmed_outcomes":
            if constraints["maximum_allocations"] == 1:
                score = -(
                    evaluation["projected_whole_outcomes"] or 0
                )
            else:
                score = -(outcomes / spend)
            key = (
                score,
                item["ad_id"],
                item["scope_id"],
            )
        elif objective == "net_value":
            projected_net = evaluation["projected_net_value_usd"]
            if projected_net is None or projected_net <= 0:
                continue
            if constraints["maximum_allocations"] == 1:
                score = -projected_net
            else:
                unit_contribution = contribution(
                    request,
                    item["ad_id"],
                    item,
                )
                net_value_per_dollar = (
                    outcome_rate * unit_contribution - 1
                )
                if net_value_per_dollar <= 0:
                    continue
                score = -net_value_per_dollar
            key = (
                score,
                item["ad_id"],
                item["scope_id"],
            )

        else:
            continue

        ranked.append((key, item))

    ranked.sort(
        key=lambda entry: entry[0]
    )

    allocations = []
    remaining_budget = budget
    spent_by_scope = defaultdict(float)
    allocated_pairs = set()

    for _, item in ranked:

        if remaining_budget <= 0:
            break

        scope_id = item["scope_id"]
        pair = (scope_id, item["ad_id"])
        if pair in allocated_pairs:
            continue

        room = _candidate_spend_room(
            item,
            remaining_budget,
            spent_by_scope[scope_id],
        )
        if room <= 0:
            continue
        projection = _candidate_projection(item, request, room)
        if not projection["projected_whole_outcomes"]:
            continue
        if (
            objective == "net_value"
            and (
                projection["projected_net_value_usd"] is None
                or projection["projected_net_value_usd"] <= 0
            )
        ):
            continue
        amount = float(room)

        allocations.append({
            "ad_variant_id": item["ad_id"],

            "scope": {
                "scope_id": scope_id,
            },

            "allocation_usd": amount,
        })

        remaining_budget = round(
            remaining_budget - amount,
            2,
        )

        spent_by_scope[scope_id] += amount
        allocated_pairs.add(pair)
        if constraints["maximum_allocations"] == 1:
            break

    remaining_budget = max(
        0,
        round(remaining_budget, 2),
    )

    return allocations, m(remaining_budget)


# ============================================================
# EVIDENCE REFERENCES
# ============================================================

def evidence(candidates, extra=()):

    result = []

    seen = {}

    def add(source_id, detail):

        if not source_id:
            return

        if source_id in seen:
            existing = result[seen[source_id]]
            if detail not in existing["detail"]:
                existing["detail"] += f" {detail}"
            return

        seen[source_id] = len(result)
        result.append({
            "source_id": source_id,
            "detail": detail,
        })

    for candidate in candidates:

        delivery = candidate["delivery"]

        add(
            candidate["ad_id"],
            (
                f"Campaign ad catalog record; source "
                f"{candidate['ad'].get('ad_source')}, brand "
                f"{candidate['ad'].get('brand')}, CTA "
                f"{candidate['ad'].get('cta')}, media "
                f"{candidate['ad'].get('media_path')}; observed "
                f"copy: {candidate['ad'].get('ad_copy')}; visual compatibility "
                f"{candidate.get('creative_compatibility', {}).get('status')} "
                f"({candidate.get('creative_compatibility', {}).get('observed_tone')})."
            ),
        )

        add(
            candidate["delivery_id"],

            (
                f"Delivery for {candidate['ad_id']} "
                f"in {candidate['scope_id']} "
                f"on {delivery.get('delivery_date')}; "
                f"spend ${candidate['spend']:.2f}."
            ),
        )

        primary = candidate["primary"].get("report")

        if primary:

            add(
                primary.get("report_id"),

                (
                    f"Qualifying {primary.get('event')} "
                    f"outcome snapshot for "
                    f"{candidate['delivery_id']}; count "
                    f"{primary.get('count')}; reported "
                    f"{primary.get('reported_on')}; authority "
                    f"{candidate['primary'].get('authority')}; "
                    f"window "
                    f"{_report_window_days(primary)} days; "
                    f"measurement definition "
                    f"{primary.get('measurement_definition') or 'not supplied'}."
                ),
            )

        secondary = candidate["secondary"].get("report")

        if secondary:

            add(
                secondary.get("report_id"),

                (
                    f"{secondary.get('metric')} "
                    f"count and denominator for "
                    f"{candidate['delivery_id']}; numerator "
                    f"{secondary.get('numerator')}, denominator "
                    f"{secondary.get('denominator')}, window "
                    f"{secondary.get('window_days')} days; measurement "
                    f"definition {secondary.get('measurement_definition') or 'not supplied'}."
                ),
            )

        limit = candidate.get("ad_limit")
        if limit:
            limit_cap = n(limit.get("max_spend_usd"))
            cap_text = (
                f"${limit_cap:.2f}"
                if limit_cap is not None
                else "not specified"
            )
            add(
                limit.get("limit_id"),
                (
                    f"Applicable spend/capacity limit for "
                    f"{candidate['ad_id']} in {candidate['scope_id']}: "
                    f"max spend {cap_text}; "
                    f"remaining capacity "
                    f"{limit.get('remaining_capacity')}. "
                    f"{limit.get('reason')}"
                ),
            )

        signed = candidate.get("signed_limit_contribution_evidence")
        if signed:
            record = signed["record"]
            add(
                record.get("limit_id"),
                (
                    f"Signed approved contribution ${signed['value']:.2f} "
                    f"per qualifying order for {candidate['ad_id']} in "
                    f"{candidate['scope_id']}; effective {record.get('effective_on')}, "
                    f"published {record.get('reported_on')}; "
                    f"{record.get('reason')}"
                ),
            )

    for source_id, detail in extra:
        add(source_id, detail)

    return result


# ============================================================
# CREATIVE RECOMMENDATIONS
# ============================================================

def creatives(request, candidates, data):

    result = []

    seen = set()

    for candidate in candidates:

        compatibility = candidate.get("creative_compatibility", {})
        if (
            compatibility.get("compatible") is True
            and compatibility.get("required_tone")
        ):
            tone = compatibility["required_tone"]
            visual_label = "black" if tone == "dark" else "white/light"
            limit = candidate.get("ad_limit") or {}
            result.append({
                "ad_variant_id": candidate["ad_id"],
                "element": "product / SKU presentation",
                "proposed_change": (
                    f"Keep the approved {visual_label} product "
                    "presentation for this placement; do not substitute "
                    "the mismatched variant."
                ),
                "reference": candidate["ad"].get("media_path"),
                "reason": (
                    f"The active placement limit requires a {visual_label} "
                    f"presentation, and the inspected asset is classified "
                    f"as {compatibility.get('observed_tone')}."
                ),
                "source_id": limit.get("limit_id"),
            })

        segments = [
            segment
            for segment in data["videos_by_delivery"].get(
                candidate["delivery_id"],
                [],
            )
            if date_ok(
                segment.get("reported_on"),
                request["as_of"],
            )
        ]

        if not segments:
            continue

        scored_segments = []
        for candidate_segment in segments:
            starts = n(candidate_segment.get("playbacks_at_start"))
            clicks = n(candidate_segment.get("cta_clicks"))
            ends = n(candidate_segment.get("playbacks_at_end"))

            if (
                starts is None
                or clicks is None
                or ends is None
                or starts <= 0
                or clicks <= 0
                or clicks > starts
                or ends < 0
                or ends > starts
            ):
                continue

            scored_segments.append((
                (
                    clicks / starts,
                    (starts - ends) / starts,
                ),
                candidate_segment,
            ))

        if not scored_segments:
            continue

        _, segment = max(scored_segments, key=lambda item: item[0])

        start = n(
            segment.get("segment_start_ms")
        )

        end = n(
            segment.get("segment_end_ms")
        )

        if start is None or end is None:
            continue

        if start < 0 or end <= start:
            continue

        start_seconds = int(start // 1000)
        end_seconds = int(end // 1000)

        reference = (
            f"{start_seconds // 60:02d}:"
            f"{start_seconds % 60:02d}–"
            f"{end_seconds // 60:02d}:"
            f"{end_seconds % 60:02d} "
            f"({int(start)}–{int(end)} ms)"
        )

        key = (
            candidate["ad_id"],
            segment.get("segment_report_id"),
        )

        if key in seen:
            continue

        seen.add(key)

        result.append({
            "ad_variant_id": candidate["ad_id"],

            "element": "video segment / opening",

            "proposed_change": (
                f"Test moving the "
                f"{start / 1000:.1f}–"
                f"{end / 1000:.1f}s segment earlier "
                f"in the video; preserve the offer "
                f"and CTA so the edit is isolated."
            ),

            "reference": reference,

            "reason": (
                "The segment has the strongest observed "
                f"CTA engagement ({int(segment['cta_clicks'])} clicks "
                f"from {int(segment['playbacks_at_start'])} starts) "
                "among the available timestamped segments for "
                "this delivery. "
                "Validate the edit on qualifying outcomes "
                "and the secondary limit before scaling. "
                "Only segment-level engagement was analyzed; "
                "the video content was not semantically inspected."
            ),

            "source_id": segment.get(
                "segment_report_id"
            ),
        })

        if len(result) >= 5:
            break

    return result


def peer_creative_recommendations(peer_result):
    recommendations = []
    for peer in peer_result.get("records", [])[:2]:
        ad_copy = peer.get("ad_copy")
        if not ad_copy:
            continue
        recommendations.append({
            "ad_variant_id": None,
            "element": "peer offer / copy comparison",
            "proposed_change": (
                "Use the peer only as a creative contrast; test a "
                "client-approved message and verify all offer terms "
                "before making an incentive claim."
            ),
            "reference": ad_copy,
            "reason": (
                f"The retrieved {peer.get('brand')} ad "
                f"{peer['ad_id']} uses the quoted copy. It is not a "
                "campaign-owned ad, and this copy alone does not establish "
                "comparative performance or authorize reusing its offer."
            ),
            "source_id": peer["source_id"],
        })
    return recommendations


# ============================================================
# A/B COMPARISONS
# ============================================================

def proposed_comparison(request, aggregates, allocations):
    """Build a test only when the request gives a clear change and slot."""

    question = request.get("question", "")
    change_pattern = re.compile(
        r"(?:A/B\s+)?test\s+would\s+show\s+whether\s+(.+?)\s+"
        r"(?:helps|improves|increases|reduces|lowers|raises)\b"
        r"|wants?\s+to\s+know\s+whether\s+(.+?)\s+"
        r"(?:helps|improves|increases|reduces|lowers|raises)\b"
        r"|test\s+that\s+([^?.]+)"
        r"|testable\s+sentence\s+that\s+tells\s+([^?.]+)"
        r"|follow[- ]?up\s+test\s+that\s+can\s+isolate\s+([^?.]+)",
        re.IGNORECASE,
    )
    change_match = change_pattern.search(question)
    varied = (
        next(
            (part.strip(" .") for part in change_match.groups() if part),
            None,
        )
        if change_match
        else None
    )
    if not varied:
        verification_sentence = re.search(
            r"test of the sentence about ([A-Za-z -]+?)"
            r"(?:\s+and\b|[?.]|$)",
            question,
            re.IGNORECASE,
        )
        verification_message = re.search(
            r"(verification[- ]message)\s+test",
            question,
            re.IGNORECASE,
        )
        if verification_sentence:
            varied = (
                f"{verification_sentence.group(1).strip()} "
                "instruction wording"
            )
        elif verification_message:
            varied = f"{verification_message.group(1)} wording"
        else:
            opening_test = re.search(
                r"(?:opening[- ]shot|opening[- ]scene)\s+test",
                question,
                re.IGNORECASE,
            )
            if opening_test:
                varied = opening_test.group(0).replace("-", " ")
    if not varied:
        return None

    slot_match = re.search(
        r"test slot in ([A-Za-z][A-Za-z .'-]*?)"
        r"(?=\s+(?:using|with|for|after)\b|[.,;]|$)",
        question,
        re.IGNORECASE,
    )
    test_market = (
        slot_match.group(1).strip()
        if slot_match
        else None
    )
    if not test_market:
        question_folded = question.casefold()
        named_markets = []
        for item in aggregates:
            scope = item["scope"]
            for value in (scope.get("region"), scope.get("country")):
                if not value:
                    continue
                position = question_folded.rfind(str(value).casefold())
                if position >= 0:
                    named_markets.append((position, str(value)))
        if named_markets:
            last_test = max(
                (
                    match.start()
                    for match in re.finditer(
                        r"\b(?:test|experiment)\b",
                        question,
                        re.IGNORECASE,
                    )
                ),
                default=-1,
            )
            nearby = [
                (position, market)
                for position, market in named_markets
                if 0 <= last_test - position <= 260
            ]
            selected = max(nearby or named_markets, key=lambda pair: pair[0])
            if len({market for _, market in named_markets}) == 1 or nearby:
                test_market = selected[1]
    if not test_market and len(allocations) != 1:
        return None

    allocated_pairs = {
        (
            item["scope"]["scope_id"],
            item["ad_variant_id"],
        )
        for item in allocations
    }
    eligible = [
        item
        for item in aggregates
        if (
            item["primary_status"] == "confirmed"
            and item["outcomes"] is not None
            and item["outcomes"] > 0
            and item.get("creative_compatibility", {}).get(
                "compatible",
                True,
            )
            and (
                not request.get("secondary_metric")
                or (
                    item["secondary_status"] == "confirmed"
                    and item["secondary_pass"] is True
                )
            )
            and (
                not test_market
                or test_market.casefold()
                in str(item["scope"].get("region") or "").casefold()
                or test_market.casefold()
                in str(item["scope"].get("country") or "").casefold()
            )
        )
    ]
    if not eligible:
        return None

    base = next(
        (
            item
            for item in eligible
            if (item["scope_id"], item["ad_id"]) in allocated_pairs
        ),
        eligible[0],
    )
    if not test_market:
        test_market = (
            base["scope"].get("region")
            or base["scope"].get("country")
            or base["scope_id"]
        )

    arms = [
        f"Current {base['ad_id']} creative in {base['scope_id']}",
        f"Same {base['ad_id']} with treatment: {varied}",
    ]
    held_fixed = [
        f"{test_market} test-slot audience and placement",
        "offer, destination, and call to action",
        "media spend per arm",
    ]

    media_patterns = [
        r"(?:at least|minimum of)\s*\$?(\d+(?:\.\d{1,2})?)"
        r"\s+of\s+media\s+per\s+arm",
        r"at\s+\$?(\d+(?:\.\d{1,2})?)\s+of\s+media\s+"
        r"for\s+each\s+arm",
        r"\$\s*(\d+(?:\.\d{1,2})?)\s*[- ]per[- ]arm\s+minimum",
    ]
    media_match = next(
        (
            match
            for pattern in media_patterns
            if (match := re.search(pattern, question, re.IGNORECASE))
        ),
        None,
    )
    fee_match = re.search(
        r"one[- ]time\s+\$?(\d+(?:\.\d{1,2})?)"
        r"\s+(?:setup\s+)?fee",
        question,
        re.IGNORECASE,
    )

    result = {
        "status": "proposed",
        "comparison_id": None,
        "arms": arms,
        "varied": [varied],
        "held_fixed": held_fixed,
    }

    deadline = request.get("decision_deadline")
    as_of = request.get("as_of")
    duration_match = re.search(
        r"\b(?:test|experiment|both arms)\b.{0,80}"
        r"\b(?:take|takes|run|runs|need|needs|require|requires)\s+"
        r"(\d+)\s+days?\b|"
        r"\b(?:delivery|reporting|results?)\s+(?:takes?|needs?|requires?)\s+"
        r"(\d+)\s+days?\b",
        question,
        re.IGNORECASE,
    )
    estimated_days = (
        int(next(group for group in duration_match.groups() if group))
        if duration_match
        else None
    )
    if deadline and as_of:
        days_available = (date.fromisoformat(deadline) - date.fromisoformat(as_of)).days
        fits_deadline = (
            estimated_days <= days_available
            if estimated_days is not None
            else None
        )
        timing_status = (
            "fits"
            if fits_deadline is True
            else "does_not_fit"
            if fits_deadline is False
            else "unknown_duration"
        )
    elif deadline:
        days_available = None
        fits_deadline = None
        timing_status = "unknown_cutoff"
    else:
        days_available = None
        fits_deadline = None
        timing_status = "no_deadline"
    result.update({
        "decision_deadline": deadline,
        "estimated_duration_days": estimated_days,
        "days_until_deadline": days_available,
        "fits_deadline": fits_deadline,
        "timing_status": timing_status,
    })

    if media_match:
        media_per_arm = float(media_match.group(1))
        setup_fee = float(fee_match.group(1)) if fee_match else 0
        test_cost = 2 * media_per_arm + setup_fee
        available = max(0, n(request.get("budget_usd")) or 0)
        available = max(
            0,
            round(
                available
                - sum(
                    float(item["allocation_usd"])
                    for item in allocations
                ),
                2,
            ),
        )
        result.update({
            "estimated_cost_usd": round(test_cost, 2),
            "available_for_test_usd": available,
            "fits_budget": test_cost <= available + 0.001,
            "budget_headroom_usd": round(
                max(0, available - test_cost),
                2,
            ),
            "shortfall_usd": round(
                max(0, test_cost - available),
                2,
            ),
        })

    if request["objective"] == "cost_per_outcome":
        outcome_rule = (
            f"Switch only if the change lowers cost per confirmed "
            f"{request['success_event']} after both arms settle."
        )
    elif request["objective"] == "max_confirmed_outcomes":
        outcome_rule = (
            f"Switch only if the change increases confirmed "
            f"{request['success_event']} outcomes at comparable spend."
        )
    else:
        outcome_rule = (
            f"Switch only if the change improves net contribution "
            f"for {request['success_event']} after both arms settle."
        )

    secondary_metric = request.get("secondary_metric")
    if secondary_metric:
        outcome_rule += (
            f" The {secondary_metric} must remain "
            f"{request.get('secondary_operator')} "
            f"{request.get('secondary_limit_pct')}%."
        )
    result["decision_rule"] = outcome_rule
    result["overall_feasibility"] = (
        "feasible"
        if result.get("fits_budget", True) is True
        and fits_deadline is True
        else "not_feasible"
        if result.get("fits_budget") is False
        or fits_deadline is False
        else "unknown"
    )
    return result


def comparisons(
    request,
    candidates,
    data,
    aggregates,
    allocations,
    reference_results=(),
):

    by_comparison = defaultdict(list)

    for candidate in candidates:

        reports = data["tests_by_delivery"].get(
            candidate["delivery_id"],
            [],
        )

        for report in reports:

            if not date_ok(
                report.get("reported_on"),
                request["as_of"],
            ):
                continue

            comparison_id = report.get("comparison_id")

            if comparison_id:
                by_comparison[comparison_id].append(
                    (report, candidate)
                )

    result = []

    for comparison_id, items in by_comparison.items():

        arm_map = defaultdict(list)

        changed_elements = []
        held_fixed = []

        for report, candidate in items:

            arm_id = report.get("arm_id")

            if not arm_id:
                continue

            arm_map[arm_id].append(candidate)

            changed = report.get("changed_element")

            if changed and changed not in changed_elements:
                changed_elements.append(changed)

            fixed = report.get("held_fixed")

            if fixed and fixed not in held_fixed:
                held_fixed.append(fixed)

        if len(arm_map) < 2:
            continue

        findings = []
        arm_names = []

        for arm, arm_candidates in sorted(arm_map.items()):

            spend = safe_sum([
                candidate["spend"]
                for candidate in arm_candidates
            ])

            known = [
                candidate
                for candidate in arm_candidates
                if (
                    candidate["primary"]["status"] == "confirmed"
                    and candidate["primary"]["value"] is not None
                )
            ]

            outcomes = (
                safe_sum([
                    candidate["primary"]["value"]
                    for candidate in known
                ])
                if known
                else None
            )

            primary_complete = len(known) == len(arm_candidates)
            cost = (
                spend / outcomes
                if (
                    primary_complete
                    and outcomes is not None
                    and outcomes > 0
                )
                else None
            )

            secondary_candidates = [
                candidate
                for candidate in arm_candidates
                if candidate["secondary"]["status"] == "confirmed"
            ]

            numerator = safe_sum([
                candidate["secondary"]["numerator"]
                for candidate in secondary_candidates
            ])

            denominator = safe_sum([
                candidate["secondary"]["denominator"]
                for candidate in secondary_candidates
            ])

            secondary_value = rate(
                numerator,
                denominator,
            )

            secondary_complete = (
                len(secondary_candidates) == len(arm_candidates)
            )
            secondary_pass = (
                compare(
                    secondary_value,
                    request.get("secondary_operator"),
                    n(request.get("secondary_limit_pct")),
                )
                if secondary_value is not None and secondary_complete
                else None
            )

            arm_names.append(arm)

            if cost is not None:

                finding = (
                    f"{arm}: spend ${spend:.2f}; "
                    f"qualifying outcomes {outcomes}; "
                    f"cost per outcome ${cost:.2f}"
                )

            else:

                if outcomes is not None:
                    finding = (
                        f"{arm}: spend ${spend:.2f}; "
                        f"{outcomes:g} settled qualifying outcomes, "
                        "with other outcome reports pending/unavailable"
                    )
                else:
                    finding = (
                        f"{arm}: spend ${spend:.2f}; "
                        "qualifying outcomes pending/unavailable"
                    )

            if request.get("secondary_metric"):

                if secondary_value is None:
                    secondary_text = "pending/unavailable"
                elif secondary_complete:
                    secondary_text = (
                        f"{secondary_value:.2f}% "
                        f"({numerator:g}/{denominator:g})"
                    )
                else:
                    secondary_text = (
                        f"partial {secondary_value:.2f}% "
                        f"({numerator:g}/{denominator:g} settled; "
                        "other reports pending/unavailable)"
                    )

                if secondary_pass is True:
                    pass_text = "passes"

                elif secondary_pass is False:
                    pass_text = "fails"

                else:
                    pass_text = "not established"

                finding += (
                    f"; {request.get('secondary_metric')} "
                    f"{secondary_text} "
                    f"({pass_text} "
                    f"{request.get('secondary_operator')} "
                    f"{request.get('secondary_limit_pct')}%)."
                )

            findings.append(finding)

        result.append({

            "status": "analyzed",

            "comparison_id": comparison_id,

            "arms": arm_names,

            "varied": changed_elements,

            "held_fixed": held_fixed,

            "finding": (
                " ".join(findings)
                + " Compare these observed arm-level results; "
                "attribute a specific creative effect only "
                "to the recorded changed element."
            ),
        })

    proposal = proposed_comparison(
        request,
        aggregates,
        allocations,
    )
    if proposal:
        result.append(proposal)

    result.extend(reference_results)

    return result


# ============================================================
# DECISION RATIONALE
# ============================================================

def rationale(
    request,
    aggregates,
    allocations,
    remaining,
    reference_results=(),
):
    aggregate_by_pair = {
        (item["scope_id"], item["ad_id"]): item
        for item in aggregates
    }
    constraints = request_constraints(request)

    chosen = []
    for allocation in allocations:
        ad_id = allocation["ad_variant_id"]
        scope_id = allocation["scope"]["scope_id"]
        item = aggregate_by_pair[(scope_id, ad_id)]

        if request["objective"] == "cost_per_outcome":
            performance = (
                f"${item['cost']:.2f} per confirmed outcome"
            )
        elif request["objective"] == "max_confirmed_outcomes":
            performance = (
                f"{item['outcomes']:.0f} confirmed outcomes"
            )
        else:
            allocation_amount = next(
                float(allocation["allocation_usd"])
                for allocation in allocations
                if (
                    allocation["ad_variant_id"] == ad_id
                    and allocation["scope"]["scope_id"]
                    == item["scope_id"]
                )
            )
            projection = _candidate_projection(
                item,
                request,
                allocation_amount,
            )
            if projection["projected_net_value_usd"] is not None:
                performance = (
                    f"{projection['projected_whole_outcomes']} projected "
                    f"whole outcomes; projected net value "
                    f"${projection['projected_net_value_usd']:.2f}"
                )
            else:
                performance = "confirmed outcome evidence"

        secondary = ""
        if request.get("secondary_metric"):
            secondary = (
                f"; {request['secondary_metric']} "
                f"{item['secondary_value']:.2f}% "
                f"{request['secondary_operator']} "
                f"{request['secondary_limit_pct']}%"
            )

        limit = item.get("ad_limit")
        if limit:
            cap = n(limit.get("max_spend_usd"))
            if cap is not None:
                secondary += f"; ad limit up to ${cap:.2f}"

        if (
            item.get("creative_compatibility", {}).get("status")
            == "confirmed"
        ):
            secondary += "; active creative restriction confirmed"

        chosen.append(
            f"{ad_id} / {scope_id}: {performance}{secondary}"
        )

    if allocations:
        reason = "Funded only placements with confirmed positive outcomes and a confirmed secondary-limit pass where required."
        if remaining > 0:
            reason += (
                " The remaining budget is unsupported by the "
                "available scope/ad spending limits or eligible evidence."
            )
    elif not aggregates:
        reason = (
            "No eligible campaign-owned delivery evidence was "
            "available in the approved scopes by the cutoff."
        )
    else:
        confirmed = [
            item
            for item in aggregates
            if (
                item["primary_status"] == "confirmed"
                and item["outcomes"] is not None
                and item["outcomes"] > 0
            )
        ]

        if not confirmed:
            reason = (
                "No placement had confirmed positive qualifying "
                "outcomes by the evidence cutoff."
            )
        elif not any(
            item.get("creative_compatibility", {}).get("compatible")
            is True
            for item in confirmed
        ):
            reason = (
                "Confirmed placements were excluded because their "
                "creative assets did not satisfy the active placement "
                "requirements."
            )
        elif request.get("secondary_metric") and not any(
            item["secondary_status"] == "confirmed"
            and item["secondary_pass"] is True
            for item in confirmed
        ):
            reason = (
                "No placement had confirmed evidence that passed "
                "the requested secondary limit."
            )
        elif (
            constraints["minimum_confirmed_outcomes"] is not None
            and not any(
                item.get("outcomes") is not None
                and item["outcomes"]
                >= constraints["minimum_confirmed_outcomes"]
                for item in confirmed
            )
        ):
            reason = (
                "No candidate met the request's minimum of "
                f"{constraints['minimum_confirmed_outcomes']} "
                "confirmed historical outcomes."
            )
        elif (
            request["objective"] == "net_value"
            and not any(
                contribution_details(
                    request,
                    item["ad_id"],
                    item,
                )["status"] == "confirmed"
                for item in confirmed
            )
            and any(
                contribution_details(
                    request,
                    item["ad_id"],
                    item,
                )["status"] == "unknown_incentive_cost"
                for item in confirmed
            )
        ):
            reason = (
                "A contribution amount is present, but its per-outcome "
                "incentive cost is unknown. The missing cost was not "
                "treated as zero, so net value cannot be verified."
            )
        elif (
            request["objective"] == "net_value"
            and not any(
                contribution(request, item["ad_id"], item) is not None
                for item in confirmed
            )
        ):
            reason = (
                "The supplied request and campaign files do not include "
                "the signed per-outcome contribution values needed for "
                "this net-value comparison. No value was inferred; the "
                "budget remains unallocated pending authoritative terms."
            )
        elif (
            request["objective"] == "net_value"
            and any(
                contribution_details(
                    request,
                    item["ad_id"],
                    item,
                )["status"] == "confirmed"
                for item in confirmed
            )
            and not any(
                _candidate_has_positive_projected_net_value(
                    item,
                    request,
                )
                for item in confirmed
            )
        ):
            reason = (
                "Signed contribution and incentive costs are supported, "
                "but no candidate has positive net value after projecting "
                "whole qualifying outcomes and media cost."
            )
        elif request["objective"] == "net_value" and not any(
            contribution(request, item["ad_id"], item) is not None
            and (
                item["outcomes"] / item["spend"]
                * contribution(request, item["ad_id"], item)
                - 1
            ) > 0
            for item in confirmed
            if item["spend"] > 0
        ):
            reason = (
                "No placement had supported positive net value per "
                "dollar at its observed qualifying-outcome rate."
            )
        elif all(
            (
                (
                    n(item["scope"].get("max_spend_usd")) is not None
                    and n(item["scope"].get("max_spend_usd")) <= 0
                )
                or (
                    item.get("ad_limit")
                    and (
                        (
                            n(item["ad_limit"].get("max_spend_usd"))
                            is not None
                            and n(item["ad_limit"].get("max_spend_usd"))
                            <= 0
                        )
                        or (
                            n(item["ad_limit"].get("remaining_capacity"))
                            is not None
                            and n(item["ad_limit"].get("remaining_capacity"))
                            <= 0
                        )
                    )
                )
            )
            for item in confirmed
        ):
            reason = (
                "All confirmed placements were blocked by zero "
                "scope/ad spend or capacity limits."
            )
        else:
            reason = (
                "No placement met the objective and all applicable "
                "eligibility, reporting, secondary, and spend-limit "
                "requirements."
            )

        if (
            constraints["deadline_status"] in (
                "invalid",
                "expired_or_unknown_cutoff",
            )
        ):
            reason = (
                "No allocation was made because the decision deadline "
                "is invalid, missing its cutoff, or already passed."
            )
        elif constraints["minimum_confirmed_outcomes"] is not None:
            if not any(
                item.get("outcomes") is not None
                and item["outcomes"]
                >= constraints["minimum_confirmed_outcomes"]
                for item in confirmed
            ):
                reason += (
                    " No candidate met the request's minimum of "
                    f"{constraints['minimum_confirmed_outcomes']} "
                    "confirmed historical outcomes."
                )

    reference_note = ""
    usable_references = [
        item.get("finding")
        for item in reference_results
        if item.get("finding")
    ]
    if usable_references:
        reference_note = (
            " Explicitly requested reference review: "
            + " ".join(usable_references)
            + " These references do not override the case's "
            "eligible-scope, cutoff, or campaign-ad rules."
        )

    return (
        f"Objective: {request['objective']}; "
        f"qualifying event: {request['success_event']}; "
        f"evidence cutoff: {request['as_of']}. "

        f"Reviewed {len(aggregates)} eligible campaign "
        "ad/scope combinations with delivery evidence. "

        "Funded placements: "
        f"{'; '.join(chosen) if chosen else 'none'}. "

        f"{reason} "

        f"Unallocated budget: ${remaining:.2f}. "
        f"{reference_note}"
    )


def normalized_words(value):
    return re.findall(r"[a-z0-9]+", str(value).casefold())


def contains_phrase(text, phrase):
    normalized_text = " ".join(normalized_words(text))
    normalized_phrase = " ".join(normalized_words(phrase))
    return bool(normalized_phrase) and (
        f" {normalized_phrase} " in f" {normalized_text} "
    )


def understand_request(request, data):
    question = request.get("question", "")
    peer_brands = sorted({
        ad.get("brand")
        for ad in data["ads"].values()
        if (
            ad.get("ad_source") != "campaign"
            and ad.get("brand")
            and contains_phrase(question, ad.get("brand"))
        )
    })
    references = list(dict.fromkeys(
        re.findall(r"\bdelivery_[A-Za-z0-9_-]+\b", question)
    ))
    return {
        "objective": request.get("objective"),
        "success_event": request.get("success_event"),
        "as_of": request.get("as_of"),
        "request_constraints": request_constraints(request),
        "budget_usd": n(request.get("budget_usd")),
        "secondary_metric": request.get("secondary_metric"),
        "secondary_operator": request.get("secondary_operator"),
        "secondary_limit_pct": n(request.get("secondary_limit_pct")),
        "campaign_id": request.get("campaign_id"),
        "requested_delivery_references": references,
        "mentioned_peer_brands": peer_brands,
        "asks_creative_analysis": bool(re.search(
            r"\b(?:creative|image|video|visual|copy|caption|headline|"
            r"cta|call to action|shot|framing|message|wording)\b",
            question,
            re.IGNORECASE,
        )),
        "asks_experiment": bool(re.search(
            r"\b(?:test|experiment|a/b|comparison|benchmark)\b",
            question,
            re.IGNORECASE,
        )),
        "asks_peer_creative": bool(re.search(
            r"\b(?:peer|competitor|borrow|copy|incentive|offer|angle)\b",
            question,
            re.IGNORECASE,
        )),
    }


def candidate_source_ids(candidate):
    ids = [
        candidate.get("ad_id"),
        candidate.get("delivery_id"),
        (candidate.get("primary", {}).get("report") or {}).get("report_id"),
        (candidate.get("secondary", {}).get("report") or {}).get("report_id"),
        (candidate.get("ad_limit") or {}).get("limit_id"),
        (
            (candidate.get("signed_limit_contribution_evidence") or {})
            .get("record", {})
            .get("limit_id")
        ),
    ]
    return list(dict.fromkeys(source_id for source_id in ids if source_id))


def summarize_tool_result(name, result):
    if name == "campaign_brief_retrieval":
        return {
            "campaign_id": result.get("campaign_id"),
            "matched_campaign_id": result.get("matched_campaign_id"),
            "brief_path": result.get("brief_path"),
            "brief_excerpt": result.get("brief_excerpt"),
        }
    if name == "scope_retrieval":
        return {
            "eligible_scope_ids": result.get("eligible_scope_ids", []),
            "scope_count": len(result.get("records", [])),
        }
    if name == "validated_eda_retrieval":
        return {
            "record_count": len(result.get("records", [])),
            "policy_effect": result.get("policy_effect", "context_only"),
            "reason": result.get("reason"),
            "summaries": [
                {
                    "ad_id": item.get("ad_id"),
                    "country": item.get("country"),
                    "region": item.get("region"),
                    "confirmed_outcomes": item.get("confirmed_outcomes"),
                    "cost_per_confirmed_outcome_usd": item.get(
                        "cost_per_confirmed_outcome_usd"
                    ),
                    "secondary_rate_pct": item.get("secondary_rate_pct"),
                    "pending_outcome_count": item.get("pending_outcome_count"),
                }
                for item in result.get("records", [])
            ],
        }
    if name == "historical_performance_retrieval":
        return {
            "candidate_count": len(result.get("records", [])),
            "candidates": [
                {
                    "ad_id": item["ad_id"],
                    "scope_id": item["scope_id"],
                    "delivery_id": item["delivery_id"],
                    "spend_usd": m(item["spend"]),
                    "primary_status": item["primary"]["status"],
                    "primary_outcomes": item["primary"]["value"],
                    "secondary_status": item["secondary"]["status"],
                    "secondary_value_pct": (
                        round(item["secondary"]["value"], 4)
                        if item["secondary"]["value"] is not None
                        else None
                    ),
                    "ad_copy": item["ad"].get("ad_copy"),
                }
                for item in result.get("records", [])
            ],
        }
    if name == "advertisement_limit_retrieval":
        return {
            "limits": [
                {
                    "limit_id": item.get("limit_id"),
                    "ad_id": item.get("ad_id"),
                    "scope_id": item.get("scope_id"),
                    "max_spend_usd": item.get("max_spend_usd"),
                    "remaining_capacity": item.get("remaining_capacity"),
                    "reason": item.get("reason"),
                }
                for item in result.get("records", [])
            ],
        }
    if name == "creative_asset_inspection":
        return {
            "media_records": [
                {
                    key: item.get(key)
                    for key in (
                        "ad_id",
                        "media_path",
                        "ad_copy",
                        "cta",
                        "status",
                        "format",
                        "width",
                        "height",
                        "file_bytes",
                        "observed_sku_tone",
                        "timestamped_segment_count",
                        "semantic_visual_analysis",
                        "limitation",
                    )
                    if key in item
                }
                for item in result.get("records", [])
            ],
        }
    if name == "peer_creative_retrieval":
        return {
            "peer_ads": [
                {
                    "ad_id": item.get("ad_id"),
                    "brand": item.get("brand"),
                    "ad_copy": item.get("ad_copy"),
                    "cta": item.get("cta"),
                    "media_path": item.get("media_path"),
                }
                for item in result.get("records", [])
            ],
        }
    if name == "explicit_delivery_reference_retrieval":
        return {
            "references": [
                {
                    key: item.get(key)
                    for key in (
                        "status",
                        "reference_delivery_id",
                        "metrics",
                        "comparability",
                        "finding",
                    )
                    if key in item
                }
                for item in result.get("records", [])
            ],
        }
    return {
        key: result[key]
        for key in (
            "campaign_id",
            "matched_campaign_id",
            "confirmed_count",
            "supported_ad_ids",
            "unsupported_ad_ids",
            "record_count",
            "allocation_count",
            "allocated_total_usd",
            "unallocated_usd",
            "verified_source_count",
        )
        if key in result
    }


def invoke_agent_tool(
    name,
    callback,
    reason,
    workflow,
    executed,
    *,
    required=False,
    reserve_calls=0,
):
    if name in executed:
        raise RuntimeError(f"Agent tool was selected more than once: {name}")

    calls = workflow["tool_calls"]
    call_limit = MAX_AGENT_TOOL_CALLS - reserve_calls
    if len(calls) >= call_limit:
        workflow["investigation"]["stop_reason"] = "tool_call_limit_reached"
        if required:
            raise RuntimeError(
                f"Required agent tool could not run within the call limit: {name}"
            )
        return {
            "status": "not_run",
            "source_ids": [],
            "reason": "Maximum tool-call limit reached.",
        }

    executed.add(name)
    started = perf_counter()
    future = AGENT_TOOL_EXECUTOR.submit(callback)
    try:
        result = future.result(timeout=AGENT_TOOL_TIMEOUT_SECONDS)
        if not isinstance(result, dict):
            raise TypeError(f"Agent tool returned a non-object result: {name}")
        status = result.get("status", "available")
        error = None
    except FutureTimeoutError:
        status = "timeout"
        error = (
            f"Tool exceeded {AGENT_TOOL_TIMEOUT_SECONDS:.1f} seconds."
        )
        result = {
            "status": status,
            "source_ids": [],
            "reason": error,
        }
    except (OSError, sqlite3.Error, ValueError) as tool_error:
        status = "error"
        error = f"{type(tool_error).__name__}: {tool_error}"
        result = {
            "status": status,
            "source_ids": [],
            "reason": error,
        }

    source_ids = list(dict.fromkeys(
        source_id
        for source_id in result.get("source_ids", [])
        if source_id
    ))
    calls.append({
        "name": name,
        "status": status,
        "reason": reason,
        "source_ids": source_ids,
        "result_summary": summarize_tool_result(name, result),
        "duration_ms": round((perf_counter() - started) * 1000, 2),
        "error": error,
    })

    if required and status in ("timeout", "error", "not_run"):
        raise RuntimeError(
            f"Required agent tool {name} failed: {error or status}"
        )
    return result


def retrieve_explicit_deliveries(request, reference_ids, data):
    scopes = data["scopes_by_case"].get(request["case_id"], [])
    eligible_scope_ids = {
        scope["scope_id"]
        for scope in scopes
        if eligible_scope(scope.get("eligible"))
    }
    results = []

    for delivery_id in reference_ids:
        delivery = data["deliveries_by_id"].get(delivery_id)
        if delivery is None:
            results.append({
                "status": "unavailable",
                "comparison_id": None,
                "reference_delivery_id": delivery_id,
                "arms": [f"Named reference {delivery_id}"],
                "varied": [],
                "held_fixed": [],
                "finding": (
                    f"{delivery_id} was not found in the supplied "
                    "delivery records."
                ),
                "source_ids": [],
            })
            continue

        source_ids = [delivery_id]
        delivery_date = delivery.get("delivery_date")
        in_cutoff = date_ok(delivery_date, request["as_of"])
        ad = data["ads"].get(delivery.get("ad_id"))
        source_ids.extend(
            [ad.get("ad_id")] if ad and ad.get("ad_id") else []
        )
        primary = (
            primary_report(
                delivery_id,
                request["success_event"],
                request["as_of"],
                data,
                _requested_window_days(request),
            )
            if in_cutoff
            else {"status": "unavailable", "value": None, "report": None}
        )
        secondary = (
            secondary_report(
                delivery_id,
                request.get("secondary_metric"),
                request["as_of"],
                data,
                _requested_window_days(request, secondary=True),
            )
            if in_cutoff and request.get("secondary_metric")
            else {"status": "unavailable", "value": None, "report": None}
        )
        for report in (primary.get("report"), secondary.get("report")):
            if report and report.get("report_id"):
                source_ids.append(report["report_id"])

        spend = n(delivery.get("spend_usd"))
        outcome_count = primary.get("value")
        unit_cost = (
            spend / outcome_count
            if (
                spend is not None
                and outcome_count is not None
                and outcome_count > 0
            )
            else None
        )
        same_campaign = bool(
            ad
            and ad.get("ad_source") == "campaign"
            and ad.get("campaign_id") == request["campaign_id"]
        )
        in_eligible_scope = (
            delivery.get("scope_id") in eligible_scope_ids
        )
        if not in_cutoff:
            status = "unavailable"
            finding = (
                f"{delivery_id} is dated {delivery_date}, after the "
                f"{request['as_of']} cutoff, and was excluded."
            )
        else:
            status = "reference"
            if primary["status"] == "confirmed":
                outcome_text = (
                    f"{outcome_count:g} confirmed "
                    f"{request['success_event']} outcomes"
                )
                if unit_cost is not None:
                    outcome_text += f" at ${unit_cost:.2f} per outcome"
            elif primary["status"] == "pending":
                outcome_text = (
                    f"{request['success_event']} outcome is pending"
                )
            else:
                outcome_text = (
                    f"{request['success_event']} outcome is unavailable"
                )
            secondary_text = ""
            if request.get("secondary_metric"):
                if secondary["status"] == "confirmed":
                    secondary_text = (
                        f"; {request['secondary_metric']} "
                        f"{secondary['value']:.2f}%"
                    )
                else:
                    secondary_text = (
                        f"; {request['secondary_metric']} "
                        f"{secondary['status']}"
                    )
            finding = (
                f"{delivery_id} ({delivery.get('ad_id')}, "
                f"{delivery.get('scope_id')}, {delivery_date}): "
                f"spend {('$' + format(spend, '.2f')) if spend is not None else 'unavailable'}; "
                f"{outcome_text}{secondary_text}. "
                f"Campaign-owned ad: {'yes' if same_campaign else 'no'}; "
                f"request-eligible scope: {'yes' if in_eligible_scope else 'no'}. "
                "This is contextual evidence, not an allocation instruction."
            )

        results.append({
            "status": status,
            "comparison_id": None,
            "reference_delivery_id": delivery_id,
            "arms": [f"Reference {delivery_id}"],
            "varied": [],
            "held_fixed": [],
            "finding": finding,
            "metrics": {
                "spend_usd": m(spend),
                "outcomes": outcome_count,
                "cost_per_outcome_usd": m(unit_cost),
                "secondary_metric": request.get("secondary_metric"),
                "secondary_value_pct": (
                    round(secondary["value"], 4)
                    if secondary.get("status") == "confirmed"
                    else None
                ),
                "primary_status": primary["status"],
                "secondary_status": secondary["status"],
            },
            "comparability": {
                "campaign_owned": same_campaign,
                "request_eligible_scope": in_eligible_scope,
                "cutoff_eligible": in_cutoff,
            },
            "source_ids": list(dict.fromkeys(source_ids)),
        })

    return {
        "status": "available" if results else "unavailable",
        "records": results,
        "source_ids": list(dict.fromkeys(
            source_id
            for item in results
            for source_id in item["source_ids"]
        )),
    }


def retrieve_peer_creatives(brands, data):
    records = [
        {
            "ad_id": ad["ad_id"],
            "brand": ad.get("brand"),
            "ad_copy": ad.get("ad_copy"),
            "cta": ad.get("cta"),
            "media_path": ad.get("media_path"),
            "source_id": ad["ad_id"],
        }
        for ad in data["ads"].values()
        if (
            ad.get("ad_source") != "campaign"
            and ad.get("brand") in brands
        )
    ]
    records.sort(key=lambda item: item["ad_id"])
    return {
        "status": "available" if records else "unavailable",
        "records": records[:5],
        "source_ids": [
            item["source_id"]
            for item in records[:5]
        ],
    }


def inspect_creative_assets(candidates, data, cutoff):
    records = []
    seen_ads = set()
    source_ids = []

    for candidate in candidates:
        ad = candidate["ad"]
        ad_id = ad["ad_id"]
        if ad_id in seen_ads:
            continue
        seen_ads.add(ad_id)
        source_ids.append(ad_id)
        media_path = ad.get("media_path")
        media = {
            "ad_id": ad_id,
            "media_path": media_path,
            "ad_copy": ad.get("ad_copy"),
            "cta": ad.get("cta"),
            "semantic_visual_analysis": "unavailable",
        }
        if not media_path:
            media.update({
                "status": "unavailable",
                "limitation": "No media path is recorded for this ad.",
            })
            records.append(media)
            continue

        media_file = (DATA / media_path).resolve()
        if DATA.resolve() not in media_file.parents:
            media.update({
                "status": "error",
                "limitation": "Media path resolves outside the supplied dataset.",
            })
            records.append(media)
            continue
        if not media_file.is_file():
            media.update({
                "status": "unavailable",
                "limitation": "The referenced media file is not present.",
            })
            records.append(media)
            continue

        suffix = media_file.suffix.casefold()
        if suffix in (".jpg", ".jpeg", ".png", ".webp"):
            try:
                from PIL import Image
            except ImportError:
                media.update({
                    "status": "partial",
                    "file_bytes": media_file.stat().st_size,
                    "limitation": (
                        "Image metadata inspection is unavailable because "
                        "Pillow is not installed; semantic visual analysis "
                        "is not implemented."
                    ),
                })
            else:
                with Image.open(media_file) as image:
                    media.update({
                        "status": "metadata_inspected",
                        "format": image.format,
                        "width": image.width,
                        "height": image.height,
                        "file_bytes": media_file.stat().st_size,
                        "limitation": (
                            "Only file metadata and any existing explicit "
                            "SKU-tone check were inspected; semantic visual "
                            "analysis is unavailable."
                        ),
                        "observed_sku_tone": candidate.get(
                            "creative_compatibility", {}
                        ).get("observed_tone"),
                    })
        elif suffix == ".mp4":
            segments = [
                segment
                for segment in data["videos_by_delivery"].get(
                    candidate["delivery_id"], []
                )
                if date_ok(segment.get("reported_on"), cutoff)
            ]
            source_ids.extend(
                segment.get("segment_report_id")
                for segment in segments
                if segment.get("segment_report_id")
            )
            media.update({
                "status": "segment_metrics_only",
                "file_bytes": media_file.stat().st_size,
                "timestamped_segment_count": len(segments),
                "limitation": (
                    "Video frames were not decoded and semantic content "
                    "was not inspected; only the timestamped segment "
                    "metrics listed in the recommendation were available."
                ),
            })
        else:
            media.update({
                "status": "metadata_only",
                "file_bytes": media_file.stat().st_size,
                "limitation": (
                    "No semantic media analyzer is available for this "
                    "file type."
                ),
            })
        records.append(media)

    return {
        "status": "available" if records else "unavailable",
        "records": records,
        "source_ids": list(dict.fromkeys(source_ids)),
    }


def _unresolved_evidence(request, analysis, context):
    unresolved = []
    if context.get("scope_retrieval", {}).get("status") != "available":
        unresolved.append("Request scopes could not be verified.")
    elif not context["scope_retrieval"].get("eligible_scope_ids"):
        unresolved.append(
            "The request contains no eligible scope for funding."
        )
    if not context.get("candidates"):
        unresolved.append(
            "No eligible campaign-owned historical delivery candidates "
            "were found."
        )
    candidates = context.get("candidates", [])
    if candidates and not any(
        item["primary"]["status"] == "confirmed"
        for item in candidates
    ):
        unresolved.append(
            "No qualifying outcome report was confirmed by the cutoff."
        )
    if request.get("secondary_metric") and candidates and not any(
        item["secondary"]["status"] == "confirmed"
        for item in candidates
    ):
        unresolved.append(
            "No secondary-metric report was confirmed by the cutoff."
        )
    if request.get("objective") == "net_value" and candidates:
        missing = sorted({
            item["ad_id"]
            for item in candidates
            if (
                item["primary"]["status"] == "confirmed"
                and contribution(request, item["ad_id"], item) is None
            )
        })
        if missing:
            unresolved.append(
                "Signed per-outcome contribution is missing for: "
                + ", ".join(missing)
                + "."
            )
    if analysis["requested_delivery_references"]:
        review = context.get("explicit_delivery_retrieval", {})
        for item in review.get("records", []):
            if item.get("status") != "reference":
                unresolved.append(item["finding"])
    media = context.get("creative_asset_inspection")
    if media and any(
        item.get("semantic_visual_analysis") == "unavailable"
        for item in media.get("records", [])
    ):
        unresolved.append(
            "Semantic image/video content was not analyzed; media claims "
            "are limited to metadata, existing explicit SKU-tone checks, "
            "copy, and timestamped segment metrics."
        )
    return list(dict.fromkeys(unresolved))


def investigate_request(request, data):
    analysis = understand_request(request, data)
    workflow = {
        "version": "local-evidence-agent-1",
        "stages": AGENT_STAGES,
        "request_understanding": analysis,
        "initial_evidence_assessment": {
            "required": [
                "cutoff-eligible request scopes",
                "campaign-owned delivery and outcome evidence",
            ],
            "potential_gaps": [],
        },
        "tool_selection": {"selected": []},
        "tool_calls": [],
        "investigation": {
            "max_tool_calls": MAX_AGENT_TOOL_CALLS,
            "timeout_seconds": AGENT_TOOL_TIMEOUT_SECONDS,
            "iterations": [],
            "unresolved": [],
            "stop_reason": "applicable tools exhausted",
        },
    }
    executed = set()
    context = {}

    def run(name, callback, reason, *, required=False):
        workflow["tool_selection"]["selected"].append(name)
        result = invoke_agent_tool(
            name,
            callback,
            reason,
            workflow,
            executed,
            required=required,
            reserve_calls=2,
        )
        context[name] = result
        workflow["investigation"]["iterations"].append({
            "iteration": len(workflow["investigation"]["iterations"]) + 1,
            "tool": name,
            "status": result.get("status"),
            "source_count": len(result.get("source_ids", [])),
        })
        return result

    campaign_id = request.get("campaign_id")
    brief = data["briefs_by_campaign"].get(campaign_id)
    if campaign_id:
        run(
            "campaign_brief_retrieval",
            lambda: {
                "status": "available" if brief else "unavailable",
                "source_ids": [brief["source_id"]] if brief else [],
                "campaign_id": campaign_id,
                "brief_path": brief["source_id"] if brief else None,
                "matched_campaign_id": (
                    brief["campaign_id"] if brief else None
                ),
                "brief_excerpt": (
                    " ".join(brief["content"].split())[:600]
                    if brief
                    else None
                ),
            },
            "Retrieve the campaign's source brief for request context.",
        )

    scopes = data["scopes_by_case"].get(request["case_id"], [])
    run(
        "scope_retrieval",
        lambda: {
            "status": "available" if scopes else "unavailable",
            "records": scopes,
            "source_ids": [scope["scope_id"] for scope in scopes],
            "eligible_scope_ids": [
                scope["scope_id"]
                for scope in scopes
                if eligible_scope(scope.get("eligible"))
            ],
        },
        "Retrieve the request-specific scope and eligibility constraints.",
        required=True,
    )

    def retrieve_history():
        records = collect(request, data, scopes)
        return {
            "status": "available",
            "records": records,
            "source_ids": list(dict.fromkeys(
                source_id
                for item in records
                for source_id in candidate_source_ids(item)
            )),
        }

    run(
        "historical_performance_retrieval",
        retrieve_history,
        "Retrieve cutoff-valid campaign-owned delivery and report records.",
        required=True,
    )
    context["candidates"] = context[
        "historical_performance_retrieval"
    ]["records"]
    candidates = context["candidates"]

    pending = []
    if request.get("secondary_metric"):
        pending.append((
            "secondary_metric_retrieval",
            lambda: {
                "status": (
                    "available"
                    if any(
                        item["secondary"]["status"] == "confirmed"
                        for item in candidates
                    )
                    else "unavailable"
                ),
                "confirmed_count": sum(
                    item["secondary"]["status"] == "confirmed"
                    for item in candidates
                ),
                "source_ids": list(dict.fromkeys(
                    item["secondary"]["report"]["report_id"]
                    for item in candidates
                    if item["secondary"].get("report")
                    and item["secondary"]["report"].get("report_id")
                )),
            },
            "Check cutoff and settlement status for the requested guardrail.",
        ))
    if request.get("objective") == "net_value":
        pending.append((
            "signed_economics_retrieval",
            lambda: {
                "status": (
                    "available"
                    if any(
                        contribution(request, item["ad_id"], item) is not None
                        for item in candidates
                    )
                    else "unavailable"
                ),
                "supported_ad_ids": sorted({
                    item["ad_id"]
                    for item in candidates
                    if contribution(request, item["ad_id"], item) is not None
                }),
                "unsupported_ad_ids": sorted({
                    item["ad_id"]
                    for item in candidates
                    if contribution(request, item["ad_id"], item) is None
                }),
                "source_ids": [request["case_id"]] + sorted({
                    item["ad_id"] for item in candidates
                }),
            },
            "Verify signed contribution evidence without inferring missing values.",
        ))
    if any(item.get("ad_limit") for item in candidates):
        pending.append((
            "advertisement_limit_retrieval",
            lambda: {
                "status": "available",
                "records": [
                    item["ad_limit"]
                    for item in candidates
                    if item.get("ad_limit")
                ],
                "source_ids": [
                    item["ad_limit"]["limit_id"]
                    for item in candidates
                    if item.get("ad_limit")
                    and item["ad_limit"].get("limit_id")
                ],
            },
            "Retrieve active ad-specific spend and capacity limits.",
        ))
    if (
        analysis["asks_creative_analysis"]
        or any(
            item.get("creative_compatibility", {}).get("required_tone")
            for item in candidates
        )
    ):
        pending.append((
            "creative_asset_inspection",
            lambda: inspect_creative_assets(
                candidates,
                data,
                request["as_of"],
            ),
            "Inspect only relevant creative metadata and available metrics.",
        ))
    has_tests = any(
        date_ok(report.get("reported_on"), request["as_of"])
        for candidate in candidates
        for report in data["tests_by_delivery"].get(
            candidate["delivery_id"], []
        )
    )
    if analysis["asks_experiment"] or has_tests:
        pending.append((
            "ab_experiment_retrieval",
            lambda: {
                "status": "available" if has_tests else "unavailable",
                "source_ids": list(dict.fromkeys(
                    report.get("comparison_id")
                    for candidate in candidates
                    for report in data["tests_by_delivery"].get(
                        candidate["delivery_id"], []
                    )
                    if (
                        date_ok(report.get("reported_on"), request["as_of"])
                        and report.get("comparison_id")
                    )
                )),
                "record_count": sum(
                    date_ok(report.get("reported_on"), request["as_of"])
                    for candidate in candidates
                    for report in data["tests_by_delivery"].get(
                        candidate["delivery_id"], []
                    )
                ),
            },
            "Retrieve existing cutoff-valid A/B arms and design metadata.",
        ))
    if analysis["mentioned_peer_brands"] and analysis["asks_peer_creative"]:
        pending.append((
            "peer_creative_retrieval",
            lambda: retrieve_peer_creatives(
                analysis["mentioned_peer_brands"],
                data,
            ),
            "Inspect the named peer's actual ad copy without treating it as campaign performance evidence.",
        ))
    if analysis["requested_delivery_references"]:
        pending.append((
            "explicit_delivery_reference_retrieval",
            lambda: retrieve_explicit_deliveries(
                request,
                analysis["requested_delivery_references"],
                data,
            ),
            "Inspect each explicitly named delivery and its cutoff-valid reports.",
        ))
    if WAREHOUSE.is_file() and (len(candidates) > 1 or analysis["asks_experiment"]):
        pending.append((
            "validated_eda_retrieval",
            lambda: retrieve_materialized_eda(
                WAREHOUSE,
                request["case_id"],
                request.get("as_of"),
            ),
            "Retrieve current, cutoff-aware EDA summaries as non-determinative context.",
        ))

    while pending:
        name, callback, reason = pending.pop(0)
        run(name, callback, reason)

    eda_context = context.get("validated_eda_retrieval", {})
    workflow["investigation"]["analytics_context"] = {
        "status": eda_context.get("status", "not_selected"),
        "policy_effect": "context_only",
        "record_count": len(eda_context.get("records", [])),
        "reason": eda_context.get("reason"),
    }
    context["scope_retrieval"] = context.get("scope_retrieval", {})
    context["explicit_delivery_retrieval"] = context.get(
        "explicit_delivery_reference_retrieval",
        {"records": [], "source_ids": []},
    )
    workflow["initial_evidence_assessment"]["potential_gaps"] = (
        _unresolved_evidence(request, analysis, context)
    )
    workflow["investigation"]["unresolved"] = (
        workflow["initial_evidence_assessment"]["potential_gaps"]
    )
    if len(workflow["tool_calls"]) >= MAX_AGENT_TOOL_CALLS - 2:
        workflow["investigation"]["stop_reason"] = "reserved validation calls"
    return analysis, context, workflow


def validate_decision(request, candidates, aggregates, allocations, remaining):
    budget = n(request.get("budget_usd"))
    if budget is None:
        raise ValueError("Request budget is not numeric.")
    constraints = request_constraints(request)
    if allocations and constraints["deadline_status"] in (
        "invalid",
        "expired_or_unknown_cutoff",
    ):
        raise ValueError("Allocation is not feasible by the decision deadline.")
    if (
        constraints["maximum_allocations"] == 1
        and len(allocations) > 1
    ):
        raise ValueError("Request permits at most one allocation.")
    allocated_total = sum(
        float(item["allocation_usd"])
        for item in allocations
    )
    if allocated_total < 0 or allocated_total > budget + 0.01:
        raise ValueError("Allocation exceeds the available request budget.")
    if abs(round(allocated_total + float(remaining), 2) - budget) > 0.01:
        raise ValueError("Allocated and unallocated budgets do not reconcile.")

    candidate_by_pair = {
        (item["scope_id"], item["ad_id"]): item
        for item in aggregates
    }
    seen = set()
    scope_totals = defaultdict(float)
    verified_allocations = []
    for item in allocations:
        pair = (
            item["scope"]["scope_id"],
            item["ad_variant_id"],
        )
        if pair in seen:
            raise ValueError(f"Duplicate allocation pair: {pair}")
        seen.add(pair)
        candidate = candidate_by_pair.get(pair)
        if candidate is None:
            raise ValueError(f"Allocation has no eligible candidate: {pair}")
        if not eligible_scope(candidate["scope"].get("eligible")):
            raise ValueError(f"Allocation uses an ineligible scope: {pair}")
        if (
            candidate["ad"].get("ad_source") != "campaign"
            or candidate["ad"].get("campaign_id")
            != request.get("campaign_id")
        ):
            raise ValueError(f"Allocation uses a non-client ad: {pair}")
        if candidate["primary_status"] != "confirmed":
            raise ValueError(f"Allocation uses unconfirmed outcomes: {pair}")
        recomputed_spend = Decimal("0")
        recomputed_outcomes = 0
        if not candidate.get("records"):
            raise ValueError(f"Allocation has no source delivery records: {pair}")
        for record in candidate["records"]:
            delivery = record["delivery"]
            if not date_ok(delivery.get("delivery_date"), request["as_of"]):
                raise ValueError(f"Allocation uses post-cutoff delivery: {pair}")
            spend = decimal_value(delivery.get("spend_usd"))
            if spend is None or spend < 0:
                raise ValueError(f"Allocation has invalid source spend: {pair}")
            recomputed_spend += spend
            report = record["primary"].get("report")
            if (
                record["primary"].get("status") != "confirmed"
                or report is None
                or report.get("event") != request.get("success_event")
                or report.get("stage") != "outcome"
                or not date_ok(report.get("reported_on"), request["as_of"])
                or (
                    report.get("settles_on")
                    and not date_ok(report.get("settles_on"), request["as_of"])
                )
                or _report_is_nonconfirming(report)
                or (
                    constraints["primary_window_days"] is not None
                    and _report_window_days(report)
                    != constraints["primary_window_days"]
                )
            ):
                raise ValueError(
                    f"Allocation lacks authoritative cutoff-valid outcomes: {pair}"
                )
            count = n(report.get("count"))
            if count is None or count < 0 or int(count) != count:
                raise ValueError(
                    f"Allocation uses invalid confirmed outcome count: {pair}"
                )
            recomputed_outcomes += int(count)
            if request.get("secondary_metric"):
                secondary = record["secondary"]
                secondary_report_row = secondary.get("report")
                if (
                    secondary.get("status") != "confirmed"
                    or secondary_report_row is None
                    or secondary_report_row.get("metric")
                    != request.get("secondary_metric")
                    or not date_ok(
                        secondary_report_row.get("reported_on"),
                        request["as_of"],
                    )
                    or (
                        secondary_report_row.get("settles_on")
                        and not date_ok(
                            secondary_report_row.get("settles_on"),
                            request["as_of"],
                        )
                    )
                    or _report_is_nonconfirming(secondary_report_row)
                    or (
                        constraints["secondary_window_days"] is not None
                        and _report_window_days(secondary_report_row)
                        != constraints["secondary_window_days"]
                    )
                ):
                    raise ValueError(
                        f"Allocation lacks valid secondary window evidence: {pair}"
                    )
        if recomputed_outcomes != candidate["outcomes"]:
            raise ValueError(
                f"Aggregated outcome count does not match source records: {pair}"
            )
        aggregate_spend = decimal_value(candidate["spend"])
        if (
            aggregate_spend is None
            or abs(recomputed_spend - aggregate_spend) > Decimal("0.0001")
        ):
            raise ValueError(
                f"Aggregated spend does not match source records: {pair}"
            )
        secondary_numerator = 0.0
        secondary_denominator = 0.0
        if request.get("secondary_metric"):
            for record in candidate["records"]:
                secondary_row = record["secondary"]["report"]
                numerator = n(secondary_row.get("numerator"))
                denominator = n(secondary_row.get("denominator"))
                if (
                    numerator is None
                    or denominator is None
                    or numerator < 0
                    or denominator <= 0
                ):
                    raise ValueError(
                        f"Allocation has invalid secondary counts: {pair}"
                    )
                secondary_numerator += numerator
                secondary_denominator += denominator
            independent_secondary = rate(
                secondary_numerator,
                secondary_denominator,
            )
            secondary_pass = compare(
                independent_secondary,
                request.get("secondary_operator"),
                n(request.get("secondary_limit_pct")),
            )
            if (
                secondary_pass is not True
                or candidate.get("secondary_pass") is not True
                or candidate.get("secondary_value") is None
                or abs(
                    independent_secondary
                    - candidate["secondary_value"]
                ) > 0.0001
            ):
                raise ValueError(
                    f"Allocation's secondary metric does not independently pass: {pair}"
                )
        if request.get("secondary_metric") and (
            candidate["secondary_status"] != "confirmed"
            or candidate["secondary_pass"] is not True
        ):
            raise ValueError(f"Allocation fails its secondary guardrail: {pair}")
        if candidate.get("creative_compatibility", {}).get(
            "compatible"
        ) is False:
            raise ValueError(f"Allocation violates a creative restriction: {pair}")
        amount = float(item["allocation_usd"])
        if amount <= 0:
            raise ValueError(f"Allocation is not positive: {pair}")
        minimum = constraints["minimum_confirmed_outcomes"]
        if minimum is not None and candidate["outcomes"] < minimum:
            raise ValueError(
                f"Allocation does not meet minimum confirmed outcomes: {pair}"
            )
        projected = projected_whole_outcomes(candidate, amount)
        if projected is None or projected <= 0:
            raise ValueError(
                f"Allocation does not project a whole qualifying outcome: {pair}"
            )
        financial = contribution_details(
            request,
            candidate["ad_id"],
            candidate,
        )
        projected_net = None
        if request.get("objective") == "net_value":
            if financial["status"] != "confirmed":
                raise ValueError(
                    f"Net-value allocation has incomplete financial terms: {pair}"
                )
            projected_net = (
                Decimal(projected)
                * Decimal(str(financial["net_unit_contribution_usd"]))
                - Decimal(str(amount))
            )
            if projected_net <= 0:
                raise ValueError(
                    f"Net-value allocation is not positive after whole-outcome projection: {pair}"
                )
        scope_totals[pair[0]] += amount
        scope_cap = n(candidate["scope"].get("max_spend_usd"))
        if scope_cap is not None and scope_totals[pair[0]] > scope_cap + 0.01:
            raise ValueError(f"Allocation exceeds scope cap: {pair[0]}")

        ad_limit = candidate.get("ad_limit") or {}
        ad_cap = n(ad_limit.get("max_spend_usd"))
        if ad_cap is not None and amount > ad_cap + 0.01:
            raise ValueError(f"Allocation exceeds ad cap: {pair}")
        remaining_capacity = n(ad_limit.get("remaining_capacity"))
        if remaining_capacity is not None:
            capacity_spend = (
                remaining_capacity
                * candidate["spend"]
                / candidate["outcomes"]
            )
            if amount > capacity_spend + 0.01:
                raise ValueError(f"Allocation exceeds ad capacity: {pair}")
        verified_allocations.append({
            "ad_id": pair[1],
            "scope_id": pair[0],
            "allocation_usd": round(amount, 2),
            "projected_whole_outcomes": projected,
            "projected_net_value_usd": (
                round(float(projected_net), 2)
                if projected_net is not None
                else None
            ),
            "financial_evidence_source_id": financial["source_id"],
        })

    return {
        "status": "passed",
        "allocation_count": len(allocations),
        "allocated_total_usd": round(allocated_total, 2),
        "unallocated_usd": round(float(remaining), 2),
        "deadline_status": constraints["deadline_status"],
        "request_constraints": constraints,
        "verified_allocations": verified_allocations,
        "source_ids": list(dict.fromkeys(
            source_id
            for candidate in candidates
            for source_id in candidate_source_ids(candidate)
        )),
    }


# ============================================================
# PROCESS ONE REQUEST
# ============================================================

def process(request, data):

    analysis, context, workflow = investigate_request(request, data)
    candidates = context["candidates"]

    aggregates = aggregate(
        candidates,
        request,
    )

    metrics = metric_objects(
        request,
        aggregates,
    )

    allocations, remaining = alloc(
        request,
        aggregates,
    )
    candidate_audits = evaluate_candidates(request, aggregates)
    aggregate_by_pair = {
        (item["scope_id"], item["ad_id"]): item
        for item in aggregates
    }
    allocated_pairs = {
        (
            item["scope"]["scope_id"],
            item["ad_variant_id"],
        )
        for item in allocations
    }
    for audit in candidate_audits:
        pair = (audit["scope_id"], audit["ad_id"])
        audit["selected"] = pair in allocated_pairs
        aggregate_item = aggregate_by_pair[pair]
        audit["primary_evidence"] = [
            {
                "delivery_id": record["delivery_id"],
                "report_id": (
                    record["primary"]["report"].get("report_id")
                    if record["primary"].get("report")
                    else None
                ),
                "status": record["primary"]["status"],
                "value": record["primary"].get("value"),
                "reported_on": (
                    record["primary"]["report"].get("reported_on")
                    if record["primary"].get("report")
                    else None
                ),
                "authority": record["primary"].get("authority"),
                "measurement_window_days": (
                    _report_window_days(record["primary"]["report"])
                    if record["primary"].get("report")
                    else None
                ),
                "measurement_definition": (
                    record["primary"]["report"].get(
                        "measurement_definition"
                    )
                    if record["primary"].get("report")
                    else None
                ),
            }
            for record in aggregate_item["records"]
        ]
        audit["secondary_evidence"] = [
            {
                "delivery_id": record["delivery_id"],
                "report_id": (
                    record["secondary"]["report"].get("report_id")
                    if record["secondary"].get("report")
                    else None
                ),
                "status": record["secondary"]["status"],
                "window_days": (
                    _report_window_days(record["secondary"]["report"])
                    if record["secondary"].get("report")
                    else None
                ),
                "numerator": record["secondary"].get("numerator"),
                "denominator": record["secondary"].get("denominator"),
            }
            for record in aggregate_item["records"]
        ]
        if audit["eligible_for_allocation"] and not audit["selected"]:
            audit["rejection_reasons"].append(
                "not selected after objective ranking and available-budget checks"
            )

    creative = creatives(
        request,
        candidates,
        data,
    )
    peer_result = context.get("peer_creative_retrieval", {})
    creative.extend(peer_creative_recommendations(peer_result))

    explicit_review = context.get(
        "explicit_delivery_reference_retrieval",
        {"records": [], "source_ids": []},
    )
    reference_results = explicit_review.get("records", [])
    public_reference_results = [
        {
            key: value
            for key, value in item.items()
            if key != "source_ids"
        }
        for item in reference_results
    ]
    comparison_results = comparisons(
        request,
        candidates,
        data,
        aggregates,
        allocations,
        public_reference_results,
    )

    workflow["decision_proposal"] = {
        "eligible_aggregate_count": sum(
            item["primary_status"] == "confirmed"
            and item["outcomes"] is not None
            and item["outcomes"] > 0
            for item in aggregates
        ),
        "allocation_pairs": [
            {
                "ad_variant_id": item["ad_variant_id"],
                "scope_id": item["scope"]["scope_id"],
                "allocation_usd": item["allocation_usd"],
            }
            for item in allocations
        ],
        "request_constraints": request_constraints(request),
        "candidate_evaluations": candidate_audits,
    }

    executed_tool_names = {
        call["name"]
        for call in workflow["tool_calls"]
    }
    workflow["tool_selection"]["selected"].append(
        "budget_scope_validation"
    )
    budget_validation = invoke_agent_tool(
        "budget_scope_validation",
        lambda: validate_decision(
            request,
            candidates,
            aggregates,
            allocations,
            remaining,
        ),
        "Independently verify source evidence, financial feasibility, deadlines, request constraints, budget, scope/ad caps, and capacity.",
        workflow,
        executed_tool_names,
        required=True,
    )

    extra_evidence = []

    for scope in data["scopes_by_case"].get(
        request["case_id"],
        [],
    ):
        extra_evidence.append((
            scope["scope_id"],
            (
                f"Request scope eligibility is "
                f"{scope.get('eligible')}; market "
                f"{scope.get('country')} / {scope.get('region')}; "
                f"scope spend cap {scope.get('max_spend_usd')}."
            ),
        ))

    brief = context.get("campaign_brief_retrieval", {})
    if brief.get("brief_path"):
        extra_evidence.append((
            brief["brief_path"],
            f"Campaign brief matched request campaign {request['campaign_id']}.",
        ))

    for item in creative:

        source_id = item.get("source_id")

        if source_id:

            extra_evidence.append((
                source_id,
                (
                    f"Source supporting the {item.get('element')} "
                    "creative recommendation."
                ),
            ))

    for reference in reference_results:
        for source_id in reference.get("source_ids", []):
            extra_evidence.append((
                source_id,
                reference.get("finding", "Explicitly requested delivery reference."),
            ))

    for item in comparison_results:

        if item.get("comparison_id"):
            extra_evidence.append((
                item["comparison_id"],
                "Recorded A/B comparison design and arm assignment.",
            ))

    evidence_refs = evidence(
        candidates,
        extra_evidence,
    )

    def verify_evidence_sources():
        unknown = sorted({
            item["source_id"]
            for item in evidence_refs
            if item["source_id"] not in data["source_ids"]
        })
        if unknown:
            raise ValueError(
                "Output contains unknown evidence source IDs: "
                + ", ".join(unknown)
            )
        return {
            "status": "passed",
            "verified_source_count": len(evidence_refs),
            "source_ids": [
                item["source_id"]
                for item in evidence_refs
            ],
        }

    workflow["tool_selection"]["selected"].append(
        "evidence_verification"
    )
    evidence_validation = invoke_agent_tool(
        "evidence_verification",
        verify_evidence_sources,
        "Verify every output evidence reference against the loaded source catalog.",
        workflow,
        executed_tool_names,
        required=True,
    )
    workflow["validation"] = {
        "budget_scope": budget_validation,
        "evidence": evidence_validation,
    }
    workflow["deterministic_policy_enforcement"] = {
        "status": "completed",
        "allocation_count": len(allocations),
        "unallocated_budget_usd": remaining,
    }
    workflow["stage_status"] = {
        stage: "completed"
        for stage in AGENT_STAGES
    }
    if workflow["investigation"]["unresolved"]:
        workflow["stage_status"]["investigation"] = "completed_with_gaps"

    output_row = {

        "case_id": request["case_id"],

        "allocations_json": j(allocations),

        "unallocated_budget_usd": remaining,

        "decision_metrics_json": j(metrics),

        "creative_recommendations_json": j(creative),

        "comparisons_json": j(comparison_results),

        "evidence_refs_json": j(evidence_refs),

        "rationale": rationale(
            request,
            aggregates,
            allocations,
            remaining,
            reference_results,
        ),
    }

    trace = {

        "case_id": request["case_id"],

        "candidate_count": len(candidates),

        "aggregate_count": len(aggregates),

        "allocations": allocations,
        "decision_audit": {
            "decision_cutoff": request["as_of"],
            "decision_deadline": request.get("decision_deadline"),
            "request_constraints": request_constraints(request),
            "candidate_evaluations": candidate_audits,
            "independently_verified_allocations": (
                budget_validation.get("verified_allocations", [])
                if budget_validation.get("status") == "passed"
                else []
            ),
        },

        "evidence_source_ids": [
            item["source_id"]
            for item in evidence_refs
        ],
        "agent_workflow": workflow,
    }

    return output_row, trace


# ============================================================
# OUTPUT VALIDATION
# ============================================================

def validate(requests, output, traces, data=None):

    if len(output) != EXPECTED_CASE_COUNT:

        raise RuntimeError(
            f"Expected {EXPECTED_CASE_COUNT} output rows, "
            f"got {len(output)}."
        )

    if len(traces) != EXPECTED_CASE_COUNT:

        raise RuntimeError(
            f"Expected {EXPECTED_CASE_COUNT} traces, "
            f"got {len(traces)}."
        )

    request_ids = [
        request["case_id"]
        for request in requests
    ]

    output_ids = [
        row["case_id"]
        for row in output
    ]

    if len(set(request_ids)) != len(request_ids):
        raise RuntimeError(
            "Duplicate case IDs found in marketing_requests.csv."
        )

    if len(set(output_ids)) != len(output_ids):
        raise RuntimeError(
            "Duplicate case IDs found in generated output."
        )

    if request_ids != output_ids:
        raise RuntimeError(
            "Output case IDs or their order do not match the requests."
        )

    scopes_by_id = {}
    if data:
        scopes_by_id = {
            scope["scope_id"]: scope
            for scopes in data["scopes_by_case"].values()
            for scope in scopes
        }

    for row, request in zip(output, requests):

        json_columns = [
            "allocations_json",
            "decision_metrics_json",
            "creative_recommendations_json",
            "comparisons_json",
            "evidence_refs_json",
        ]

        for column in json_columns:

            try:
                value = json.loads(row[column])

            except (TypeError, json.JSONDecodeError) as error:

                raise RuntimeError(
                    f"Invalid JSON in {column} "
                    f"for {row['case_id']}: {error}"
                )

            if not isinstance(value, list):

                raise RuntimeError(
                    f"{column} must contain a JSON array "
                    f"for {row['case_id']}."
                )

        allocations = json.loads(
            row["allocations_json"]
        )
        confirmed_by_pair = {}
        if data:
            confirmed_by_pair = {
                (item["scope_id"], item["ad_id"]): item
                for item in aggregate(
                    collect(request, data),
                    request,
                )
            }

        spent = 0.0
        allocated_pairs = set()
        spent_by_scope = defaultdict(float)
        spent_by_pair = defaultdict(float)

        for allocation in allocations:

            amount = n(
                allocation.get("allocation_usd")
            )

            if amount is None or amount <= 0:

                raise RuntimeError(
                    f"Invalid allocation amount in {row['case_id']}."
                )

            scope_id = (
                allocation.get("scope", {}).get("scope_id")
            )
            ad_id = allocation.get("ad_variant_id")

            if not scope_id:
                raise RuntimeError(
                    f"Missing scope ID in allocation for {row['case_id']}."
                )

            if not ad_id:
                raise RuntimeError(
                    f"Missing ad ID in allocation for {row['case_id']}."
                )

            pair = (scope_id, ad_id)
            if pair in allocated_pairs:
                raise RuntimeError(
                    f"Duplicate ad/scope allocation in {row['case_id']}."
                )

            allocated_pairs.add(pair)
            spent += amount
            spent_by_scope[scope_id] += amount
            spent_by_pair[pair] += amount

            if data:
                scope = scopes_by_id.get(scope_id)
                ad = data["ads"].get(ad_id)
                if (
                    scope is None
                    or scope.get("case_id") != request["case_id"]
                    or not eligible_scope(scope.get("eligible"))
                ):
                    raise RuntimeError(
                        f"Ineligible or foreign scope {scope_id} "
                        f"in {row['case_id']}."
                    )
                if (
                    ad is None
                    or ad.get("ad_source") != "campaign"
                    or ad.get("campaign_id") != request["campaign_id"]
                ):
                    raise RuntimeError(
                        f"Ineligible or foreign campaign ad {ad_id} "
                        f"in {row['case_id']}."
                    )

        if data:
            for scope_id, amount in spent_by_scope.items():
                scope = scopes_by_id[scope_id]
                cap = n(scope.get("max_spend_usd"))
                if cap is not None and amount > cap + 0.01:
                    raise RuntimeError(
                        f"Scope cap exceeded for {scope_id} "
                        f"in {row['case_id']}."
                    )

            for (scope_id, ad_id), amount in spent_by_pair.items():
                limit = applicable_ad_limit(
                    scope_id,
                    ad_id,
                    request["as_of"],
                    data,
                )
                if limit:
                    cap = n(limit.get("max_spend_usd"))
                    if cap is not None and amount > cap + 0.01:
                        raise RuntimeError(
                            f"Ad-specific cap exceeded for {ad_id} "
                            f"in {scope_id} ({row['case_id']})."
                        )
                    capacity = n(limit.get("remaining_capacity"))
                    if capacity is not None and amount > 0:
                        source = confirmed_by_pair.get((scope_id, ad_id))
                        if (
                            source is None
                            or source["outcomes"] is None
                            or source["outcomes"] <= 0
                            or (
                                amount * source["outcomes"]
                                / source["spend"]
                                > capacity + 0.01
                            )
                        ):
                            raise RuntimeError(
                                f"Ad capacity exceeded or unsupported "
                                f"for {ad_id} in {scope_id} "
                                f"({row['case_id']})."
                            )

        unallocated = n(
            row["unallocated_budget_usd"]
        )

        budget = n(
            request.get("budget_usd")
        )

        if unallocated is None or unallocated < 0:

            raise RuntimeError(
                f"Invalid unallocated budget for {row['case_id']}."
            )

        if budget is None or budget < 0:

            raise RuntimeError(
                f"Invalid request budget for {row['case_id']}."
            )

        if abs(
            spent + unallocated - budget
        ) > 0.02:

            raise RuntimeError(
                f"Budget reconciliation failed for {row['case_id']}: "
                f"allocated={spent:.2f}, "
                f"unallocated={unallocated:.2f}, "
                f"budget={budget:.2f}."
            )


# ============================================================
# MAIN
# ============================================================

def main():

    print("=" * 60)
    print("DETERMINISTIC CAMPAIGN DECISION ENGINE")
    print("=" * 60)

    print("\nLoading campaign data...")

    requests, data = load()

    print(f"Loaded requests: {len(requests)}")
    print(f"Loaded campaign ads: {len(data['ads'])}")

    output = []
    traces = []

    print("\nProcessing campaign requests...")

    for index, request in enumerate(requests, start=1):

        row, trace = process(
            request,
            data,
        )

        output.append(row)
        traces.append(trace)

        if index % 100 == 0:
            print(
                f"Processed {index}/{len(requests)} requests"
            )

    print("\nValidating generated output...")

    validate(
        requests,
        output,
        traces,
        data,
    )

    with OUTPUT.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=COLUMNS,
            lineterminator="\n",
        )

        writer.writeheader()
        writer.writerows(output)

    TRACE.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with TRACE.open(
        "w",
        encoding="utf-8",
        newline="\n",
    ) as file:

        for trace in traces:

            file.write(
                json.dumps(
                    trace,
                    ensure_ascii=False,
                    allow_nan=False,
                )
                + "\n"
            )

    allocated_cases = sum(
        bool(json.loads(row["allocations_json"]))
        for row in output
    )

    unallocated_cases = (
        len(output) - allocated_cases
    )

    print("\n" + "=" * 60)
    print("PROCESSING COMPLETED SUCCESSFULLY")
    print("=" * 60)

    print(f"Output file: {OUTPUT}")
    print(f"Output rows: {len(output)}")

    print(f"Allocated cases: {allocated_cases}")
    print(f"Unallocated cases: {unallocated_cases}")

    print(f"Trace file: {TRACE}")
    print(f"Trace records: {len(traces)}")

    print("\nAll validation checks passed.")


if __name__ == "__main__":
    main()