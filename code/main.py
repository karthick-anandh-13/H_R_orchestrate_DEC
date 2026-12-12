from __future__ import annotations

import csv
import json
import math
import re
import sqlite3

from collections import defaultdict
from contextlib import closing
from pathlib import Path


# ============================================================
# PATHS AND CONSTANTS
# ============================================================

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "dataset"
OUTPUT = ROOT / "output.csv"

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

    data = {
        "ads": {
            item["ad_id"]: item
            for item in ads
        },

        "scopes_by_case": defaultdict(list),

        "deliveries_by_scope": defaultdict(list),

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

    return requests, data


# ============================================================
# REPORT SELECTION
# ============================================================

def latest(reports, cutoff):
    """Return the latest report available by the cutoff date."""

    eligible = [
        report
        for report in reports
        if date_ok(report.get("reported_on"), cutoff)
    ]

    return max(
        eligible,
        key=lambda report: (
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

def primary_report(delivery_id, event, cutoff, data):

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

    report = latest(reports, cutoff)

    if report is None:
        return {
            "value": None,
            "status": "unavailable",
            "report": None,
        }

    count = n(report.get("count"))

    if count is None or count < 0:
        return {
            "value": None,
            "status": "pending",
            "report": report,
        }

    settles_on = report.get("settles_on")

    if settles_on and not date_ok(settles_on, cutoff):
        return {
            "value": None,
            "reported_value": count,
            "status": "pending",
            "report": report,
        }

    return {
        "value": count,
        "status": "confirmed",
        "report": report,
    }


# ============================================================
# SECONDARY METRIC REPORTS
# ============================================================

def secondary_report(delivery_id, metric, cutoff, data):

    reports = [
        report
        for report in data["secondary_by_delivery"].get(
            delivery_id,
            [],
        )
        if report.get("metric") == metric
    ]

    report = latest(reports, cutoff)

    if report is None:
        return {
            "numerator": None,
            "denominator": None,
            "value": None,
            "status": "unavailable",
            "report": None,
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
        }

    return {
        "numerator": numerator,
        "denominator": denominator,
        "value": value,
        "status": "confirmed",
        "report": report,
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


def contribution(request, ad_id):
    """
    Find the signed contribution for one qualifying outcome.

    A missing incentive cost means no additional per-outcome
    incentive was specified.
    """

    question = request.get("question", "")

    raw_incentive_cost = request.get("incentive_cost_usd")
    incentive_cost = n(
        raw_incentive_cost
    )

    if (
        raw_incentive_cost not in (None, "")
        and incentive_cost is None
    ):
        return None

    incentive_cost = incentive_cost or 0

    for amount, candidate_ad_id in _SIGNED.findall(question):

        if candidate_ad_id == ad_id:

            signed_amount = float(amount)
            return signed_amount - incentive_cost

    outcome_value = n(
        request.get("outcome_value_usd")
    )

    if outcome_value is not None:
        return outcome_value - incentive_cost

    return None


# ============================================================
# CANDIDATE COLLECTION
# ============================================================

def collect(request, data):

    candidates = []

    cutoff = request["as_of"]
    event = request["success_event"]
    metric = request.get("secondary_metric")

    campaign_id = request["campaign_id"]
    limit_cache = {}

    scopes = data["scopes_by_case"].get(
        request["case_id"],
        [],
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
            )

            if metric:
                secondary = secondary_report(
                    delivery_id,
                    metric,
                    cutoff,
                    data,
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

        if objective == "cost_per_outcome":

            value = item["cost"]

        elif objective == "max_confirmed_outcomes":

            value = item["outcomes"]

        elif objective == "net_value":

            unit_value = contribution(
                request,
                item["ad_id"],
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
        })

    return result


# ============================================================
# ALLOCATION
# ============================================================

def alloc(request, aggregates):
    """Rank suitable candidates and allocate the available budget."""

    budget = n(request.get("budget_usd"))

    if budget is None or budget <= 0:
        return [], m(max(0, budget or 0))

    objective = request["objective"]

    ranked = []

    for item in aggregates:

        if item["primary_status"] != "confirmed":
            continue

        if (
            item.get("creative_compatibility", {}).get("compatible")
            is False
        ):
            continue

        outcomes = item["outcomes"]

        if outcomes is None or outcomes <= 0:
            continue

        if request.get("secondary_metric"):

            if item["secondary_status"] != "confirmed":
                continue

            if item["secondary_pass"] is not True:
                continue

        scope_cap = n(item["scope"].get("max_spend_usd"))
        ad_limit = item.get("ad_limit") or {}
        ad_cap = n(ad_limit.get("max_spend_usd"))
        remaining_capacity = n(
            ad_limit.get("remaining_capacity")
        )

        if (
            (scope_cap is not None and scope_cap <= 0)
            or (ad_cap is not None and ad_cap <= 0)
            or (
                remaining_capacity is not None
                and remaining_capacity <= 0
            )
        ):
            continue

        spend = item["spend"]

        if spend <= 0:
            continue

        outcome_rate = outcomes / spend

        # ----------------------------------------------------
        # COST PER OUTCOME
        # Lower cost is better.
        # ----------------------------------------------------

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

        # ----------------------------------------------------
        # MAX CONFIRMED OUTCOMES
        # Higher confirmed outcome count is better.
        # ----------------------------------------------------

        elif objective == "max_confirmed_outcomes":

            score = -outcomes

            key = (
                score,
                item["ad_id"],
                item["scope_id"],
            )

        # ----------------------------------------------------
        # NET VALUE
        # Higher net value per dollar is better.
        # ----------------------------------------------------

        elif objective == "net_value":

            unit_contribution = contribution(
                request,
                item["ad_id"],
            )

            if unit_contribution is None:
                continue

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

        room = remaining_budget
        scope_cap = n(item["scope"].get("max_spend_usd"))
        if scope_cap is not None:
            room = min(
                room,
                max(0, scope_cap - spent_by_scope[scope_id]),
            )

        ad_limit = item.get("ad_limit") or {}
        ad_cap = n(ad_limit.get("max_spend_usd"))
        if ad_cap is not None:
            room = min(room, ad_cap)

        remaining_capacity = n(
            ad_limit.get("remaining_capacity")
        )
        if remaining_capacity is not None:
            capacity_spend = (
                remaining_capacity * item["spend"] / item["outcomes"]
            )
            room = min(room, capacity_spend)

        amount = math.floor(max(0, room) * 100 + 1e-9) / 100

        if amount <= 0:
            continue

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

    seen = set()

    def add(source_id, detail):

        if not source_id:
            return

        if source_id in seen:
            return

        seen.add(source_id)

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
                f"visual compatibility "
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
                    f"{candidate['delivery_id']}."
                ),
            )

        secondary = candidate["secondary"].get("report")

        if secondary:

            add(
                secondary.get("report_id"),

                (
                    f"{secondary.get('metric')} "
                    f"count and denominator for "
                    f"{candidate['delivery_id']}."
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
                "and the secondary limit before scaling."
            ),

            "source_id": segment.get(
                "segment_report_id"
            ),
        })

        if len(result) >= 5:
            break

    return result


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
        r"|test\s+that\s+([^?.]+)",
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
    return result


def comparisons(request, candidates, data, aggregates, allocations):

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

    return result


# ============================================================
# DECISION RATIONALE
# ============================================================

def rationale(request, aggregates, allocations, remaining):
    aggregate_by_pair = {
        (item["scope_id"], item["ad_id"]): item
        for item in aggregates
    }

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
            unit_value = contribution(request, ad_id)
            net_value = (
                item["outcomes"] * unit_value - item["spend"]
                if unit_value is not None
                else None
            )
            performance = (
                f"${net_value:.2f} observed net value"
                if net_value is not None
                else "confirmed outcome evidence"
            )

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
            request["objective"] == "net_value"
            and not any(
                contribution(request, item["ad_id"]) is not None
                for item in confirmed
            )
        ):
            reason = (
                "The supplied request and campaign files do not include "
                "the signed per-outcome contribution values needed for "
                "this net-value comparison. No value was inferred; the "
                "budget remains unallocated pending authoritative terms."
            )
        elif request["objective"] == "net_value" and not any(
            contribution(request, item["ad_id"]) is not None
            and (
                item["outcomes"] / item["spend"]
                * contribution(request, item["ad_id"])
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
    )


# ============================================================
# PROCESS ONE REQUEST
# ============================================================

def process(request, data):

    candidates = collect(
        request,
        data,
    )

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

    creative = creatives(
        request,
        candidates,
        data,
    )

    comparison_results = comparisons(
        request,
        candidates,
        data,
        aggregates,
        allocations,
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

    for item in creative:

        source_id = item.get("source_id")

        if source_id:

            extra_evidence.append((
                source_id,
                "Timestamped video-segment evidence supporting the creative recommendation.",
            ))

    for item in comparison_results:

        extra_evidence.append((
            item["comparison_id"],
            "Recorded A/B comparison design and arm assignment.",
        ))

    evidence_refs = evidence(
        candidates,
        extra_evidence,
    )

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
        ),
    }

    trace = {

        "case_id": request["case_id"],

        "candidate_count": len(candidates),

        "aggregate_count": len(aggregates),

        "allocations": allocations,

        "evidence_source_ids": [
            item["source_id"]
            for item in evidence_refs
        ],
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