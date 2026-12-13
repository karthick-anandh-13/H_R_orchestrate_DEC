from __future__ import annotations

import argparse
import json
import sqlite3

from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

if __package__:
    from .pipeline import DEFAULT_DATABASE, ROOT, PipelineError
else:
    from pipeline import DEFAULT_DATABASE, ROOT, PipelineError


DEFAULT_OUTPUT = ROOT / "artifacts" / "eda"


def _utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _connect(database, read_only=False):
    database = Path(database).resolve()
    if not database.exists():
        raise FileNotFoundError(
            f"Warehouse not found: {database}. Run the ETL/ELT pipeline first."
        )
    if read_only:
        uri = database.as_uri() + "?mode=ro"
        connection = sqlite3.connect(uri, timeout=15, uri=True)
    else:
        connection = sqlite3.connect(database, timeout=15)
    connection.row_factory = sqlite3.Row
    if read_only:
        connection.execute("PRAGMA query_only=ON")
    return connection


def _read(connection, table, where=""):
    return pd.read_sql_query(
        f'SELECT * FROM "{table}" {where}',
        connection,
    )


def _blank(value):
    return value is None or pd.isna(value) or str(value).strip() == ""


def _date(value):
    if _blank(value):
        return None
    parsed = pd.to_datetime(str(value)[:10], errors="coerce")
    if pd.isna(parsed):
        return None
    return parsed.date()


def _eligible_report(reported_on, settles_on, cutoff):
    report_date = _date(reported_on)
    cutoff_date = _date(cutoff)
    settle_date = _date(settles_on)
    settlement_valid_or_missing = (
        _blank(settles_on)
        or (settle_date is not None and settle_date <= cutoff_date)
    ) if cutoff_date is not None else False
    return (
        report_date is not None
        and cutoff_date is not None
        and report_date <= cutoff_date
        and settlement_valid_or_missing
    )


def _latest_reports(reports, cutoff, key_columns):
    if reports.empty:
        return reports.copy()
    frame = reports.copy()
    frame["_report_date"] = pd.to_datetime(
        frame["reported_on"].astype(str).str[:10],
        errors="coerce",
    )
    cutoff_date = pd.to_datetime(str(cutoff)[:10], errors="coerce")
    frame = frame[
        frame["_report_date"].notna()
        & pd.notna(cutoff_date)
        & (frame["_report_date"] <= cutoff_date)
    ]
    if frame.empty:
        return frame
    frame = frame.sort_values(["_report_date", "report_id"])
    return frame.drop_duplicates(key_columns, keep="last")


def _quality_metrics(connection):
    latest_run = connection.execute(
        "SELECT run_id FROM pipeline_runs "
        "WHERE status IN ('completed','completed_with_issues',"
        "'completed_with_findings') ORDER BY completed_at DESC LIMIT 1"
    ).fetchone()
    active_issues = []
    if latest_run:
        active_issues = [
            dict(row)
            for row in connection.execute(
                """
                SELECT severity,issue_code,source_path,record_id,message
                FROM quality_issues
                WHERE status='open' AND last_seen_run_id=?
                ORDER BY CASE severity
                    WHEN 'error' THEN 0 WHEN 'warning' THEN 1 ELSE 2 END,
                    issue_code,source_path
                """,
                (latest_run[0],),
            )
        ]
    issue_counts = {}
    for item in active_issues:
        issue_counts[item["severity"]] = issue_counts.get(item["severity"], 0) + 1
    processed = _read(
        connection,
        "processed_records",
        "WHERE analysis_eligible=1",
    )
    if processed.empty:
        return {
            "records_by_entity": {},
            "missingness": [],
            "duplicate_identifiers": [],
            "duplicate_content_groups": [],
            "active_issues": active_issues,
            "active_issue_counts": issue_counts,
        }

    entity_counts = (
        processed.groupby("entity_type")
        .size()
        .sort_values(ascending=False)
        .to_dict()
    )
    missingness = []
    duplicate_ids = []
    for entity_type, group in processed.groupby("entity_type"):
        expanded = pd.json_normalize(
            group["normalized_json"].map(json.loads).tolist()
        )
        for column in expanded.columns:
            missing_count = int(expanded[column].map(_blank).sum())
            if missing_count:
                missingness.append({
                    "entity_type": entity_type,
                    "field": column,
                    "missing_count": missing_count,
                    "record_count": len(expanded),
                    "missing_pct": round(
                        100 * missing_count / max(1, len(expanded)), 2
                    ),
                })
        if "entity_id" in group:
            counts = group.groupby("entity_id").size()
            duplicate_ids.extend(
                {
                    "entity_type": entity_type,
                    "entity_id": str(identifier),
                    "count": int(count),
                }
                for identifier, count in counts[counts > 1].items()
            )

    hashes = processed.groupby(
        ["entity_type", "record_hash"]
    ).size()
    duplicate_content = [
        {
            "entity_type": entity_type,
            "record_hash": record_hash,
            "count": int(count),
        }
        for (entity_type, record_hash), count in hashes[hashes > 1].items()
    ]
    return {
        "records_by_entity": {
            key: int(value) for key, value in entity_counts.items()
        },
        "missingness": sorted(
            missingness,
            key=lambda item: (-item["missing_count"], item["entity_type"], item["field"]),
        ),
        "duplicate_identifiers": duplicate_ids,
        "duplicate_content_groups": duplicate_content,
        "active_issues": active_issues,
        "active_issue_counts": issue_counts,
    }


def _build_performance(connection):
    requests = _read(
        connection,
        "fact_requests",
        "WHERE analysis_eligible=1",
    )
    scopes = _read(
        connection,
        "fact_scopes",
        "WHERE analysis_eligible=1",
    )
    deliveries = _read(
        connection,
        "fact_deliveries",
        "WHERE analysis_eligible=1",
    )
    ads = _read(
        connection,
        "dim_ads",
        "WHERE analysis_eligible=1",
    )
    outcomes = _read(
        connection,
        "fact_outcome_reports",
        "WHERE analysis_eligible=1",
    )
    secondary = _read(
        connection,
        "fact_secondary_reports",
        "WHERE analysis_eligible=1",
    )

    if requests.empty or scopes.empty or deliveries.empty:
        return pd.DataFrame(), {
            "requests": requests,
            "scopes": scopes,
            "deliveries": deliveries,
            "outcomes": outcomes,
            "secondary": secondary,
        }

    ad_lookup = {
        row["ad_id"]: row
        for _, row in ads.iterrows()
        if not _blank(row.get("ad_id"))
    }
    scope_lookup = {
        row["scope_id"]: row
        for _, row in scopes.iterrows()
        if not _blank(row.get("scope_id"))
    }
    delivery_lookup = {
        row["delivery_id"]: row
        for _, row in deliveries.iterrows()
        if not _blank(row.get("delivery_id"))
    }
    outcome_by_delivery = {
        key: frame
        for key, frame in outcomes.groupby("delivery_id")
    } if not outcomes.empty else {}
    secondary_by_delivery = {
        key: frame
        for key, frame in secondary.groupby("delivery_id")
    } if not secondary.empty else {}

    output = []
    for _, request in requests.iterrows():
        case_id = request.get("case_id")
        campaign_id = request.get("campaign_id")
        cutoff = request.get("as_of")
        cutoff_date = _date(cutoff)
        if cutoff_date is None:
            continue
        request_scopes = [
            scope for scope in scope_lookup.values()
            if str(scope.get("case_id")) == str(case_id)
            and str(scope.get("eligible")) in ("1", "1.0", "True", "true")
        ]
        request_scope_ids = {str(scope["scope_id"]) for scope in request_scopes}
        for delivery in deliveries.to_dict("records"):
            scope_id = str(delivery.get("scope_id"))
            if scope_id not in request_scope_ids:
                continue
            delivery_date = _date(delivery.get("delivery_date"))
            if delivery_date is None or delivery_date > cutoff_date:
                continue
            ad = ad_lookup.get(delivery.get("ad_id"))
            if ad is None or str(ad.get("campaign_id")) != str(campaign_id):
                continue
            if ad.get("ad_source") != "campaign":
                continue

            outcome_value = None
            outcome_report_id = None
            outcome_status = "unavailable"
            event = request.get("success_event")
            relevant_outcomes = outcome_by_delivery.get(
                delivery.get("delivery_id"),
                pd.DataFrame(),
            )
            if not relevant_outcomes.empty:
                selected = relevant_outcomes[
                    (relevant_outcomes["event"] == event)
                    & (relevant_outcomes["stage"] == "outcome")
                ]
                latest = _latest_reports(
                    selected,
                    cutoff,
                    ["delivery_id", "event", "stage"],
                )
                if not latest.empty:
                    report = latest.iloc[-1]
                    outcome_report_id = report.get("report_id")
                    if _eligible_report(
                        report.get("reported_on"),
                        report.get("settles_on"),
                        cutoff,
                    ):
                        try:
                            outcome_value = float(report.get("count"))
                        except (TypeError, ValueError):
                            outcome_value = None
                        if outcome_value is not None and not np.isfinite(outcome_value):
                            outcome_value = None
                        outcome_status = (
                            "confirmed"
                            if outcome_value is not None and outcome_value >= 0
                            else "pending"
                        )
                    else:
                        outcome_status = "pending"

            secondary_value = None
            secondary_report_id = None
            secondary_status = "unavailable"
            secondary_numerator = None
            secondary_denominator = None
            metric = request.get("secondary_metric")
            relevant_secondary = secondary_by_delivery.get(
                delivery.get("delivery_id"),
                pd.DataFrame(),
            )
            if not _blank(metric) and not relevant_secondary.empty:
                selected = relevant_secondary[
                    relevant_secondary["metric"] == metric
                ]
                latest = _latest_reports(
                    selected,
                    cutoff,
                    ["delivery_id", "metric"],
                )
                if not latest.empty:
                    report = latest.iloc[-1]
                    secondary_report_id = report.get("report_id")
                    try:
                        numerator = float(report.get("numerator"))
                        denominator = float(report.get("denominator"))
                    except (TypeError, ValueError):
                        numerator, denominator = None, None
                    if (
                        numerator is not None and not np.isfinite(numerator)
                    ) or (
                        denominator is not None and not np.isfinite(denominator)
                    ):
                        numerator, denominator = None, None
                    if (
                        _eligible_report(
                            report.get("reported_on"),
                            report.get("settles_on"),
                            cutoff,
                        )
                        and numerator is not None
                        and denominator is not None
                        and denominator > 0
                        and numerator >= 0
                    ):
                        secondary_value = numerator / denominator * 100
                        secondary_status = "confirmed"
                        secondary_numerator = numerator
                        secondary_denominator = denominator
                    else:
                        secondary_status = "pending"

            scope = scope_lookup[scope_id]
            output.append({
                "case_id": case_id,
                "campaign_id": campaign_id,
                "as_of": str(cutoff)[:10],
                "objective": request.get("objective"),
                "budget_usd": request.get("budget_usd"),
                "ad_id": delivery.get("ad_id"),
                "delivery_id": delivery.get("delivery_id"),
                "scope_id": scope_id,
                "country": scope.get("country"),
                "region": scope.get("region"),
                "audience": scope.get("audience"),
                "platform": scope.get("platform"),
                "channel": scope.get("channel"),
                "impressions": delivery.get("impressions"),
                "clicks": delivery.get("clicks"),
                "interactions": delivery.get("interactions"),
                "video_starts": delivery.get("video_starts"),
                "spend_usd": delivery.get("spend_usd"),
                "qualifying_outcomes": outcome_value,
                "confirmed_spend_usd": (
                    delivery.get("spend_usd")
                    if outcome_status == "confirmed"
                    else None
                ),
                "outcome_status": outcome_status,
                "outcome_report_id": outcome_report_id,
                "secondary_metric": metric,
                "secondary_rate_pct": secondary_value,
                "secondary_numerator": secondary_numerator,
                "secondary_denominator": secondary_denominator,
                "secondary_status": secondary_status,
                "secondary_report_id": secondary_report_id,
            })
    return pd.DataFrame(output), {
        "requests": requests,
        "scopes": scopes,
        "deliveries": deliveries,
        "outcomes": outcomes,
        "secondary": secondary,
    }


def _group_summary(frame, dimensions):
    if frame.empty:
        return pd.DataFrame()
    grouped = frame.groupby(dimensions, dropna=False).agg(
        delivery_count=("delivery_id", "nunique"),
        impressions=("impressions", "sum"),
        clicks=("clicks", "sum"),
        spend_usd=("spend_usd", "sum"),
        confirmed_spend_usd=("confirmed_spend_usd", "sum"),
        confirmed_outcomes=(
            "qualifying_outcomes",
            lambda values: values.sum(min_count=1),
        ),
        confirmed_delivery_count=(
            "outcome_status",
            lambda values: int((values == "confirmed").sum()),
        ),
        secondary_numerator=(
            "secondary_numerator",
            lambda values: values.sum(min_count=1),
        ),
        secondary_denominator=(
            "secondary_denominator",
            lambda values: values.sum(min_count=1),
        ),
        pending_outcome_count=(
            "outcome_status",
            lambda values: int((values == "pending").sum()),
        ),
    ).reset_index()
    grouped["ctr_pct"] = np.where(
        grouped["impressions"] > 0,
        100 * grouped["clicks"] / grouped["impressions"],
        np.nan,
    )
    grouped["cost_per_confirmed_outcome_usd"] = np.where(
        grouped["confirmed_outcomes"] > 0,
        grouped["confirmed_spend_usd"] / grouped["confirmed_outcomes"],
        np.nan,
    )
    grouped["secondary_rate_pct"] = np.where(
        grouped["secondary_denominator"] > 0,
        100
        * grouped["secondary_numerator"]
        / grouped["secondary_denominator"],
        np.nan,
    )
    return grouped


def _outliers(frame):
    findings = []
    for field in ("spend_usd", "impressions", "clicks", "qualifying_outcomes"):
        if field not in frame or frame[field].notna().sum() < 4:
            continue
        values = pd.to_numeric(frame[field], errors="coerce").dropna()
        q1, q3 = values.quantile([0.25, 0.75])
        spread = q3 - q1
        if spread <= 0:
            continue
        low, high = q1 - 1.5 * spread, q3 + 1.5 * spread
        unusual = frame[
            pd.to_numeric(frame[field], errors="coerce").lt(low)
            | pd.to_numeric(frame[field], errors="coerce").gt(high)
        ]
        for _, item in unusual.iterrows():
            findings.append({
                "field": field,
                "case_id": item.get("case_id"),
                "delivery_id": item.get("delivery_id"),
                "value": float(item[field]),
                "lower_bound": float(low),
                "upper_bound": float(high),
                "note": "Statistical flag only; source record is retained.",
            })
    return findings


def _budget_summary(performance, requests, scopes):
    base = requests[[
        "case_id", "campaign_id", "as_of", "budget_usd",
    ]].drop_duplicates()
    base["requested_budget_usd"] = pd.to_numeric(
        base.pop("budget_usd"),
        errors="coerce",
    )
    if performance.empty:
        base["eligible_scope_cap_usd"] = np.nan
        base["historical_campaign_delivery_spend_usd"] = np.nan
        base["historical_delivery_count"] = 0
    else:
        spend = performance.groupby(
            ["case_id", "campaign_id", "as_of"],
            dropna=False,
        ).agg(
            historical_campaign_delivery_spend_usd=("spend_usd", "sum"),
            historical_delivery_count=("delivery_id", "nunique"),
        ).reset_index()
        base = base.merge(
            spend,
            on=["case_id", "campaign_id", "as_of"],
            how="left",
            validate="one_to_one",
        )
        base["historical_delivery_count"] = (
            base["historical_delivery_count"].fillna(0).astype(int)
        )
        base["historical_campaign_delivery_spend_usd"] = (
            base["historical_campaign_delivery_spend_usd"].fillna(0)
        )
        eligible_scopes = scopes[
            scopes["eligible"].astype(str).isin(("1", "1.0", "True", "true"))
        ].copy()
        if eligible_scopes.empty:
            scope_caps = pd.DataFrame(columns=["case_id", "eligible_scope_cap_usd"])
        else:
            eligible_scopes["max_spend_usd"] = pd.to_numeric(
                eligible_scopes["max_spend_usd"],
                errors="coerce",
            )
            scope_caps = eligible_scopes.groupby(
                "case_id",
                dropna=False,
            )["max_spend_usd"].sum(min_count=1).reset_index(
                name="eligible_scope_cap_usd"
            )
        base = base.merge(
            scope_caps,
            on="case_id",
            how="left",
            validate="many_to_one",
        )
    base["observed_spend_pct_of_request_budget"] = np.where(
        base["requested_budget_usd"] > 0,
        100
        * base["historical_campaign_delivery_spend_usd"]
        / base["requested_budget_usd"],
        np.nan,
    )
    return base


def _late_report_counts(requests, scopes, deliveries, outcomes, secondary):
    requests_by_case = {
        str(row.get("case_id")): row
        for row in requests.to_dict("records")
        if not _blank(row.get("case_id"))
    }
    scope_case = {
        str(row.get("scope_id")): str(row.get("case_id"))
        for row in scopes.to_dict("records")
    }
    delivery_case = {
        str(row.get("delivery_id")): scope_case.get(str(row.get("scope_id")))
        for row in deliveries.to_dict("records")
    }
    counts = {
        "outcome_reports_published_after_cutoff": 0,
        "outcome_reports_settled_after_cutoff": 0,
        "secondary_reports_published_after_cutoff": 0,
        "secondary_reports_settled_after_cutoff": 0,
    }
    for label, frame in (("outcome", outcomes), ("secondary", secondary)):
        if frame.empty:
            continue
        for report in frame.to_dict("records"):
            case_id = delivery_case.get(str(report.get("delivery_id")))
            request = requests_by_case.get(str(case_id))
            if not request:
                continue
            cutoff = _date(request.get("as_of"))
            if cutoff is None:
                continue
            published = _date(report.get("reported_on"))
            settled = _date(report.get("settles_on"))
            if published and published > cutoff:
                counts[f"{label}_reports_published_after_cutoff"] += 1
            if settled and settled > cutoff:
                counts[f"{label}_reports_settled_after_cutoff"] += 1
    return counts


def _ab_summary(connection, requests, scopes, deliveries, performance):
    tests = _read(
        connection,
        "fact_ab_tests",
        "WHERE analysis_eligible=1",
    )
    deliveries = _read(
        connection,
        "fact_deliveries",
        "WHERE analysis_eligible=1",
    )
    if tests.empty or deliveries.empty:
        return pd.DataFrame()
    if requests.empty or scopes.empty:
        return pd.DataFrame()
    scope_cases = scopes[["scope_id", "case_id"]].drop_duplicates()
    request_cutoffs = requests[["case_id", "campaign_id", "as_of"]].drop_duplicates()
    delivery_scopes = deliveries[["delivery_id", "scope_id"]].drop_duplicates()
    scoped_tests = tests.merge(
        delivery_scopes,
        on="delivery_id",
        how="inner",
        validate="many_to_one",
    ).merge(
        scope_cases,
        on="scope_id",
        how="inner",
        validate="many_to_one",
    ).merge(
        request_cutoffs,
        on="case_id",
        how="inner",
        validate="many_to_one",
    )
    scoped_tests["_reported_date"] = pd.to_datetime(
        scoped_tests["reported_on"].astype(str).str[:10],
        errors="coerce",
    )
    scoped_tests["_cutoff_date"] = pd.to_datetime(
        scoped_tests["as_of"].astype(str).str[:10],
        errors="coerce",
    )
    scoped_tests = scoped_tests[
        scoped_tests["_reported_date"].notna()
        & scoped_tests["_cutoff_date"].notna()
        & (scoped_tests["_reported_date"] <= scoped_tests["_cutoff_date"])
    ]
    if scoped_tests.empty:
        return pd.DataFrame()
    if performance.empty:
        return pd.DataFrame()
    performance_columns = [
        "case_id", "delivery_id", "spend_usd", "impressions", "clicks",
        "qualifying_outcomes", "confirmed_spend_usd", "outcome_status",
        "secondary_rate_pct", "secondary_numerator",
        "secondary_denominator",
    ]
    joined = scoped_tests.merge(
        performance[performance_columns],
        on=["case_id", "delivery_id"],
        how="inner",
        validate="many_to_one",
    )
    if joined.empty:
        return pd.DataFrame()
    summary = joined.groupby(
        [
            "case_id", "campaign_id", "comparison_id", "arm_id",
            "assignment_method", "changed_element", "held_fixed",
        ],
        dropna=False,
    ).agg(
        delivery_count=("delivery_id", "nunique"),
        spend_usd=("spend_usd", "sum"),
        impressions=("impressions", "sum"),
        clicks=("clicks", "sum"),
        confirmed_outcomes=(
            "qualifying_outcomes",
            lambda values: values.sum(min_count=1),
        ),
        confirmed_spend_usd=("confirmed_spend_usd", "sum"),
        confirmed_delivery_count=(
            "outcome_status",
            lambda values: int((values == "confirmed").sum()),
        ),
        pending_outcome_count=(
            "outcome_status",
            lambda values: int((values == "pending").sum()),
        ),
        secondary_numerator=(
            "secondary_numerator",
            lambda values: values.sum(min_count=1),
        ),
        secondary_denominator=(
            "secondary_denominator",
            lambda values: values.sum(min_count=1),
        ),
    ).reset_index()
    summary["cost_per_confirmed_outcome_usd"] = np.where(
        summary["confirmed_outcomes"] > 0,
        summary["confirmed_spend_usd"] / summary["confirmed_outcomes"],
        np.nan,
    )
    summary["secondary_rate_pct"] = np.where(
        summary["secondary_denominator"] > 0,
        100
        * summary["secondary_numerator"]
        / summary["secondary_denominator"],
        np.nan,
    )
    return summary


def _correlations(frame):
    columns = [
        column for column in (
            "impressions", "clicks", "interactions", "video_starts",
            "spend_usd", "qualifying_outcomes", "secondary_rate_pct",
        )
        if column in frame and pd.to_numeric(frame[column], errors="coerce").notna().sum() >= 3
    ]
    if len(columns) < 2:
        return {}
    numeric = frame[columns].apply(pd.to_numeric, errors="coerce")
    return {
        row: {
            column: (
                None if pd.isna(value) else round(float(value), 6)
            )
            for column, value in values.items()
        }
        for row, values in numeric.corr(method="pearson").iterrows()
    }


def _save_charts(frame, campaign, market, quality, output_directory):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import seaborn as sns

    charts = []
    sns.set_theme(style="whitegrid")
    if not campaign.empty:
        usable = campaign.dropna(subset=["confirmed_outcomes"]).nlargest(
            15, "confirmed_outcomes"
        )
        if not usable.empty:
            chart = usable.copy()
            chart["campaign_id"] = chart["campaign_id"].astype(str)
            fig, axis = plt.subplots(figsize=(11, 6))
            sns.barplot(
                data=chart,
                x="confirmed_outcomes",
                y="campaign_id",
                color="#3B82F6",
                ax=axis,
            )
            axis.set_title("Top campaigns by cutoff-valid confirmed outcomes")
            axis.set_xlabel("Confirmed outcomes (request/campaign evidence rows)")
            axis.set_ylabel("Campaign")
            fig.tight_layout()
            path = output_directory / "campaign_outcomes.png"
            fig.savefig(path, dpi=140)
            plt.close(fig)
            charts.append(path.name)
    if not market.empty:
        usable = market.dropna(subset=["spend_usd"]).nlargest(15, "spend_usd")
        if not usable.empty:
            chart = usable.copy()
            chart["market"] = chart["country"].fillna("Unknown").astype(str)
            chart["market"] += " / " + chart["region"].fillna("Unknown").astype(str)
            fig, axis = plt.subplots(figsize=(11, 6))
            sns.barplot(
                data=chart,
                x="spend_usd",
                y="market",
                color="#10B981",
                ax=axis,
            )
            axis.set_title("Historical observed delivery spend by market")
            axis.set_xlabel("Observed spend (USD; not recommended allocation)")
            axis.set_ylabel("Market")
            fig.tight_layout()
            path = output_directory / "market_spend.png"
            fig.savefig(path, dpi=140)
            plt.close(fig)
            charts.append(path.name)
    if quality.get("missingness"):
        chart = pd.DataFrame(quality["missingness"]).head(15)
        chart["label"] = chart["entity_type"] + "." + chart["field"]
        fig, axis = plt.subplots(figsize=(11, 6))
        sns.barplot(
            data=chart,
            x="missing_pct",
            y="label",
            color="#F59E0B",
            ax=axis,
        )
        axis.set_title("Fields with the most missing values")
        axis.set_xlabel("Records missing (%)")
        axis.set_ylabel("Entity field")
        fig.tight_layout()
        path = output_directory / "data_missingness.png"
        fig.savefig(path, dpi=140)
        plt.close(fig)
        charts.append(path.name)
    return charts


def _save_budget_chart(budget_summary, output_directory):
    if budget_summary.empty:
        return None
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import seaborn as sns

    chart = budget_summary.dropna(
        subset=[
            "requested_budget_usd",
            "historical_campaign_delivery_spend_usd",
        ]
    )
    if chart.empty:
        return None
    fig, axis = plt.subplots(figsize=(8, 6))
    sns.scatterplot(
        data=chart,
        x="requested_budget_usd",
        y="historical_campaign_delivery_spend_usd",
        hue="campaign_id",
        legend=False,
        alpha=0.75,
        ax=axis,
    )
    axis.set_title("Observed historical delivery spend vs request budget")
    axis.set_xlabel("Request budget (USD)")
    axis.set_ylabel("Observed campaign delivery spend (USD)")
    fig.tight_layout()
    path = output_directory / "observed_spend_vs_budget.png"
    fig.savefig(path, dpi=140)
    plt.close(fig)
    return path.name


def _write_materialized(connection, frame, run_id):
    connection.execute("""
        CREATE TABLE IF NOT EXISTS eda_case_ad_summary(
            case_id TEXT NOT NULL,
            campaign_id TEXT,
            as_of TEXT,
            ad_id TEXT,
            country TEXT,
            region TEXT,
            platform TEXT,
            channel TEXT,
            delivery_count INTEGER,
            impressions REAL,
            clicks REAL,
            spend_usd REAL,
            confirmed_spend_usd REAL,
            confirmed_outcomes REAL,
            cost_per_confirmed_outcome_usd REAL,
            ctr_pct REAL,
            secondary_rate_pct REAL,
            pending_outcome_count INTEGER,
            source_ids_json TEXT NOT NULL,
            eda_run_id TEXT NOT NULL,
            PRIMARY KEY(case_id,ad_id,country,region,platform,channel)
        )
    """)
    connection.execute("""
        CREATE TABLE IF NOT EXISTS eda_run_summary(
            eda_run_id TEXT PRIMARY KEY,
            generated_at TEXT NOT NULL,
            warehouse_pipeline_run_id TEXT NOT NULL,
            warehouse_source_record_count INTEGER NOT NULL,
            scored_request_count INTEGER NOT NULL,
            cutoff_eligible_delivery_rows INTEGER NOT NULL,
            excluded_reference_record_count INTEGER NOT NULL
        )
    """)
    summary_columns = {
        row["name"]
        for row in connection.execute("PRAGMA table_info(eda_run_summary)")
    }
    if "warehouse_pipeline_run_id" not in summary_columns:
        connection.execute(
            "ALTER TABLE eda_run_summary ADD COLUMN "
            "warehouse_pipeline_run_id TEXT NOT NULL DEFAULT ''"
        )
    connection.execute("DELETE FROM eda_case_ad_summary")
    if not frame.empty:
        grouped = frame.groupby(
            [
                "case_id", "campaign_id", "as_of", "ad_id", "country",
                "region", "platform", "channel",
            ],
            dropna=False,
        )
        records = []
        for keys, group in grouped:
            source_ids = sorted({
                str(value)
                for value in group[
                    ["delivery_id", "outcome_report_id", "secondary_report_id"]
                ].values.flatten()
                if not _blank(value)
            })
            confirmed = group["qualifying_outcomes"].sum(min_count=1)
            spend = pd.to_numeric(group["spend_usd"], errors="coerce").sum()
            confirmed_spend = pd.to_numeric(
                group["confirmed_spend_usd"],
                errors="coerce",
            ).sum(min_count=1)
            records.append((
                *keys,
                int(group["delivery_id"].nunique()),
                float(pd.to_numeric(group["impressions"], errors="coerce").sum()),
                float(pd.to_numeric(group["clicks"], errors="coerce").sum()),
                float(spend),
                None if pd.isna(confirmed_spend) else float(confirmed_spend),
                None if pd.isna(confirmed) else float(confirmed),
                (
                    float(confirmed_spend / confirmed)
                    if (
                        not pd.isna(confirmed_spend)
                        and not pd.isna(confirmed)
                        and confirmed > 0
                    )
                    else None
                ),
                (
                    float(100 * group["clicks"].sum() / group["impressions"].sum())
                    if group["impressions"].sum() > 0
                    else None
                ),
                (
                    (
                        float(
                            group["secondary_numerator"].sum(min_count=1)
                            / group["secondary_denominator"].sum(min_count=1)
                            * 100
                        )
                        if (
                            group["secondary_denominator"].notna().any()
                            and group["secondary_denominator"].sum(min_count=1) > 0
                        )
                        else None
                    )
                    if group["secondary_rate_pct"].notna().any()
                    else None
                ),
                int((group["outcome_status"] == "pending").sum()),
                json.dumps(source_ids, separators=(",", ":")),
                run_id,
            ))
        connection.executemany(
            """
            INSERT INTO eda_case_ad_summary(
                case_id,campaign_id,as_of,ad_id,country,region,platform,channel,
                delivery_count,impressions,clicks,spend_usd,confirmed_spend_usd,
                confirmed_outcomes,cost_per_confirmed_outcome_usd,ctr_pct,
                secondary_rate_pct,pending_outcome_count,source_ids_json,eda_run_id
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            records,
        )
    source_record_count = connection.execute(
        "SELECT COUNT(*) FROM processed_records WHERE analysis_eligible=1"
    ).fetchone()[0]
    request_count = connection.execute(
        "SELECT COUNT(*) FROM fact_requests WHERE analysis_eligible=1"
    ).fetchone()[0]
    total_records = connection.execute(
        "SELECT COUNT(*) FROM processed_records"
    ).fetchone()[0]
    latest_pipeline_run = connection.execute(
        "SELECT run_id FROM pipeline_runs "
        "WHERE status IN ('completed','completed_with_issues',"
        "'completed_with_findings') "
        "ORDER BY completed_at DESC LIMIT 1"
    ).fetchone()
    if latest_pipeline_run is None:
        raise PipelineError("Cannot materialize EDA before a successful pipeline run.")
    connection.execute(
        """
        INSERT INTO eda_run_summary(
            eda_run_id,generated_at,warehouse_source_record_count,
            scored_request_count,cutoff_eligible_delivery_rows,
            excluded_reference_record_count,warehouse_pipeline_run_id
        ) VALUES(?,?,?,?,?,?,?)
        """,
        (
            run_id,
            _utc_now(),
            source_record_count,
            request_count,
            len(frame),
            total_records - source_record_count,
            latest_pipeline_run[0],
        ),
    )
    connection.commit()


def _jsonable(value):
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_jsonable(item) for item in value]
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return None if np.isnan(value) else float(value)
    if pd.isna(value) if not isinstance(value, (dict, list, tuple)) else False:
        return None
    return value


def run_eda(database=DEFAULT_DATABASE, output_directory=DEFAULT_OUTPUT):
    output_directory = Path(output_directory).resolve()
    output_directory.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    try:
        with closing(_connect(database)) as connection:
            quality = _quality_metrics(connection)
            performance, sources = _build_performance(connection)
            campaign_summary = _group_summary(performance, ["campaign_id"])
            ad_summary = _group_summary(performance, ["campaign_id", "ad_id"])
            market_summary = _group_summary(
                performance,
                ["country", "region", "platform", "channel"],
            )
            objective_summary = _group_summary(
                performance,
                ["objective"],
            )
            budget_summary = _budget_summary(
                performance,
                sources["requests"],
                sources["scopes"],
            )
            ab_summary = _ab_summary(
                connection,
                sources["requests"],
                sources["scopes"],
                sources["deliveries"],
                performance,
            )
            late_counts = _late_report_counts(
                sources["requests"],
                sources["scopes"],
                sources["deliveries"],
                sources["outcomes"],
                sources["secondary"],
            )
            correlations = _correlations(performance)
            outlier_findings = _outliers(performance)
            charts = _save_charts(
                performance,
                campaign_summary,
                market_summary,
                quality,
                output_directory,
            )
            budget_chart = _save_budget_chart(
                budget_summary,
                output_directory,
            )
            if budget_chart:
                charts.append(budget_chart)
            _write_materialized(connection, performance, run_id)
            evidence_coverage = {
                "delivery_rows": int(len(performance)),
                "with_confirmed_primary_report": int(
                    (performance["outcome_status"] == "confirmed").sum()
                ) if not performance.empty else 0,
                "with_pending_primary_report": int(
                    (performance["outcome_status"] == "pending").sum()
                ) if not performance.empty else 0,
                "with_confirmed_secondary_report": int(
                    (performance["secondary_status"] == "confirmed").sum()
                ) if not performance.empty else 0,
                "with_secondary_report_unavailable_or_pending": int(
                    (performance["secondary_status"] != "confirmed").sum()
                ) if not performance.empty else 0,
            }
            report = {
                "eda_run_id": run_id,
                "generated_at": _utc_now(),
                "warehouse": str(Path(database).resolve()),
                "reference_output_records_excluded_from_analysis": True,
                "quality": quality,
                "evidence_coverage": evidence_coverage,
                "report_cutoff_exclusions": late_counts,
                "campaign_performance": campaign_summary.to_dict("records"),
                "advertisement_performance": ad_summary.to_dict("records"),
                "market_performance": market_summary.to_dict("records"),
                "objective_performance": objective_summary.to_dict("records"),
                "budget_scope_utilization": budget_summary.to_dict("records"),
                "ab_test_design_summaries": ab_summary.to_dict("records"),
                "correlations": correlations,
                "outliers": outlier_findings,
                "charts": charts,
                "interpretation_note": (
                    "Descriptive, cutoff-aware evidence only. These aggregates "
                    "do not recommend allocations or override deterministic policy."
                ),
            }
            report = _jsonable(report)
    except sqlite3.Error as error:
        raise PipelineError(f"Unable to query EDA warehouse: {error}") from error

    (output_directory / "eda_latest.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    pd.DataFrame(performance).to_csv(
        output_directory / "cutoff_delivery_performance.csv",
        index=False,
        encoding="utf-8",
    )
    campaign_summary.to_csv(
        output_directory / "campaign_performance.csv",
        index=False,
        encoding="utf-8",
    )
    ad_summary.to_csv(
        output_directory / "advertisement_performance.csv",
        index=False,
        encoding="utf-8",
    )
    market_summary.to_csv(
        output_directory / "market_performance.csv",
        index=False,
        encoding="utf-8",
    )
    ab_summary.to_csv(
        output_directory / "ab_test_design_summary.csv",
        index=False,
        encoding="utf-8",
    )
    budget_summary.to_csv(
        output_directory / "budget_scope_utilization.csv",
        index=False,
        encoding="utf-8",
    )
    lines = [
        "# Exploratory data analysis",
        "",
        f"- Run: `{run_id}`",
        f"- Warehouse: `{Path(database).resolve()}`",
        "- Input output/reference records are excluded from scored analytics.",
        f"- Eligible historical delivery rows: {evidence_coverage['delivery_rows']}",
        f"- Primary report coverage (confirmed/pending): "
        f"{evidence_coverage['with_confirmed_primary_report']} / "
        f"{evidence_coverage['with_pending_primary_report']}",
        f"- Secondary report coverage (confirmed): "
        f"{evidence_coverage['with_confirmed_secondary_report']}",
        "",
        "## Data quality",
        "",
        f"- Records by entity: `{json.dumps(quality['records_by_entity'], sort_keys=True)}`",
        f"- Missing-field findings: {len(quality['missingness'])}",
        f"- Duplicate entity identifiers: {len(quality['duplicate_identifiers'])}",
        f"- Duplicate content groups: {len(quality['duplicate_content_groups'])}",
        f"- Current open findings by severity: "
        f"`{json.dumps(quality['active_issue_counts'], sort_keys=True)}`",
        f"- Statistical outlier flags: {len(outlier_findings)} (review only; no rows removed)",
        "",
        "## Cutoff and leakage checks",
        "",
        f"- Report publication after `as_of`: `{json.dumps(late_counts, sort_keys=True)}`",
        "- Only deliveries dated on/before each scored request's `as_of` and "
        "reports published and settled by that cutoff contribute to confirmed metrics.",
        "- Supplied sample requests and reference outputs are not used in scored analysis.",
        "",
        "## Statistical summaries",
        "",
        f"- Campaign groups: {len(campaign_summary)}",
        f"- Campaign/ad groups: {len(ad_summary)}",
        f"- Market groups: {len(market_summary)}",
        f"- Request budget/scope utilization records: {len(budget_summary)}",
        f"- Cutoff-valid comparison arms with campaign performance: {len(ab_summary)}",
        "- Pearson correlations are descriptive and not causal evidence.",
        "- Historical delivery spend is shown against each request budget for context; "
        "it is not a remaining-budget calculation or a recommended allocation.",
        "",
        "## Generated charts",
        "",
    ]
    lines.extend(f"- `{chart}`" for chart in charts)
    lines.extend([
        "",
        "EDA findings are evidence context only; the campaign allocation engine "
        "continues to enforce eligibility, cutoffs, budget, scope/ad limits, "
        "secondary restrictions, and evidence requirements deterministically.",
        "",
    ])
    (output_directory / "eda_latest.md").write_text(
        "\n".join(lines),
        encoding="utf-8",
    )
    return report


def request_context(database, case_id, as_of=None):
    with closing(_connect(database, read_only=True)) as connection:
        latest_pipeline_run = connection.execute(
            "SELECT run_id FROM pipeline_runs "
            "WHERE status IN ('completed','completed_with_issues',"
            "'completed_with_findings') "
            "ORDER BY completed_at DESC LIMIT 1"
        ).fetchone()
        latest_eda_run = connection.execute(
            "SELECT warehouse_pipeline_run_id FROM eda_run_summary "
            "ORDER BY generated_at DESC LIMIT 1"
        ).fetchone()
        if (
            latest_pipeline_run is None
            or latest_eda_run is None
            or latest_pipeline_run[0] != latest_eda_run[0]
        ):
            return {
                "status": "unavailable",
                "source_ids": [],
                "reason": "The materialized EDA summary is stale or unavailable.",
            }
        where = "WHERE case_id=?"
        parameters = [case_id]
        if as_of is not None:
            where += " AND as_of=?"
            parameters.append(str(as_of)[:10])
        rows = list(connection.execute(
            f"""
            SELECT case_id,campaign_id,as_of,ad_id,country,region,
                   platform,channel,delivery_count,impressions,clicks,
                   spend_usd,confirmed_spend_usd,confirmed_outcomes,
                   cost_per_confirmed_outcome_usd,ctr_pct,
                   secondary_rate_pct,pending_outcome_count,source_ids_json
            FROM eda_case_ad_summary
            {where}
            ORDER BY cost_per_confirmed_outcome_usd IS NULL,
                     cost_per_confirmed_outcome_usd,ad_id
            """,
            tuple(parameters),
        ))
        if not rows:
            return {
                "status": "unavailable",
                "source_ids": [],
                "reason": "No materialized cutoff-aware EDA summary for this case.",
            }
        records = []
        source_ids = []
        for row in rows:
            item = dict(row)
            item["source_ids"] = json.loads(item.pop("source_ids_json"))
            source_ids.extend(item["source_ids"])
            records.append(item)
        return {
            "status": "available",
            "case_id": case_id,
            "records": records,
            "source_ids": sorted(set(source_ids)),
            "policy_effect": "context_only",
        }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Generate cutoff-aware EDA from the SQLite warehouse."
    )
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE)
    parser.add_argument("--output-directory", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args(argv)
    result = run_eda(args.database, args.output_directory)
    print(json.dumps({
        "eda_run_id": result["eda_run_id"],
        "delivery_rows": result["evidence_coverage"]["delivery_rows"],
        "charts": result["charts"],
        "report": str(args.output_directory.resolve() / "eda_latest.md"),
    }, indent=2))


if __name__ == "__main__":
    main()
