"""Dashboard for the published reconciliation results.

Usage: streamlit run dashboard/app.py

The environment variable RECONSPARK_DATA_DIR selects a data directory other than ./data.
"""

import os
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from published_run import DETAIL_VIEWS, ROW_LIMIT, PublishedRun

from reconspark.storage.snapshots import SnapshotError

# Each status keeps its color in every chart and under every filter.
STATUS_COLORS = {
    "MISSING_PAYMENT": "#257de0",
    "PARTIAL_PAYMENT": "#f47230",
    "OVERPAYMENT": "#00b894",
    "MISSING_SETTLEMENT": "#257de0",
    "SETTLEMENT_MISMATCH": "#f47230",
}
BLUE, ORANGE = "#257de0", "#f47230"
PENDING = {"PENDING_PAYMENT", "PENDING_SETTLEMENT"}
STATUSES = {
    "order": [
        "MATCHED",
        "PENDING_PAYMENT",
        "MISSING_PAYMENT",
        "PARTIAL_PAYMENT",
        "OVERPAYMENT",
    ],
    "settlement": [
        "MATCHED",
        "PENDING_SETTLEMENT",
        "MISSING_SETTLEMENT",
        "SETTLEMENT_MISMATCH",
    ],
}
ALL_STATUSES = list(dict.fromkeys(STATUSES["order"] + STATUSES["settlement"]))
VIEW_NAMES = {
    "order_reconciliation": "Orders",
    "settlement_reconciliation": "Payments and settlements",
    "orphan_payments": "Orphan payments",
    "orphan_settlements": "Orphan settlements",
}


def main() -> None:
    st.set_page_config(page_title="ReconSpark", layout="wide")
    data_dir = Path(os.environ.get("RECONSPARK_DATA_DIR", "data"))

    st.title("ReconSpark")
    st.info("All data shown here is synthetic. It does not describe real transactions.")
    try:
        run = PublishedRun.current(data_dir / "gold")
    except SnapshotError as error:
        st.error(str(error))
        return
    if run is None:
        st.warning(
            f"No results have been published in {data_dir / 'gold'}. Run the pipeline first."
        )
        return
    snapshot = run.snapshot
    st.caption(
        f"Run {snapshot.run_id} · results as of {snapshot.as_of:%Y-%m-%d %H:%M} UTC · "
        f"processed {snapshot.created_at:%Y-%m-%d %H:%M} UTC · rules {snapshot.rule_version}"
    )

    metrics = run.metrics("status_metrics")
    daily = run.metrics("daily_metrics")
    first, last = daily["metric_date"].min(), daily["metric_date"].max()
    all_providers = sorted(metrics["provider"].dropna().unique())
    date_filter, provider_filter, status_filter = st.columns(3)
    dates = date_filter.date_input("Dates (UTC)", (first, last), first, last)
    if len(dates) != 2:
        st.info("Select an end date.")
        return
    providers = provider_filter.multiselect(
        "Payment provider", all_providers, help="Orders have no provider and are not affected."
    )
    statuses = status_filter.multiselect("Status", ALL_STATUSES)

    metrics = metrics[metrics["metric_date"].between(*dates)]
    daily = daily[daily["metric_date"].between(*dates)]
    if providers:
        metrics = metrics[metrics["provider"].isin(providers) | metrics["provider"].isna()]
    # The overview keeps all statuses, because rates need matched and discrepant records.
    orders = metrics[metrics["reconciliation"] == "order"]
    settlements = metrics[metrics["reconciliation"] == "settlement"]
    show_overview(orders, settlements, daily)
    if statuses:
        orders = orders[orders["status"].isin(statuses)]
        settlements = settlements[settlements["status"].isin(statuses)]
    show_charts(orders, settlements)
    show_details(run, dates, providers, statuses)


def show_overview(orders: pd.DataFrame, settlements: pd.DataFrame, daily: pd.DataFrame) -> None:
    st.header("Overview")
    st.subheader("Orders and payments")
    show_figures(
        [
            ("Orders", count(orders)),
            ("Expected payments", dollars(orders["expected_cents"].sum())),
            ("Captured for orders", dollars(orders["actual_cents"].sum())),
            ("Reconciliation rate", rate(orders)),
            ("Pending orders", count(pending(orders))),
            ("Discrepant orders", count(discrepant(orders))),
            ("Exposure", dollars(discrepant(orders)["absolute_exposure_cents"].sum())),
        ]
    )
    st.subheader("Payments and settlements")
    show_figures(
        [
            ("Captured", dollars(settlements["captured_amount_cents"].sum())),
            ("Refunded", dollars(settlements["refunded_amount_cents"].sum())),
            ("Expected settlement", dollars(settlements["expected_cents"].sum())),
            ("Actual settlement", dollars(settlements["actual_cents"].sum())),
            ("Reconciliation rate", rate(settlements)),
            ("Pending", count(pending(settlements))),
            ("Discrepant", count(discrepant(settlements))),
            ("Exposure", dollars(discrepant(settlements)["absolute_exposure_cents"].sum())),
        ]
    )
    st.caption(
        "Reconciliation rate = matched / (matched + discrepant). Pending records are not due yet "
        "and are left out. Exposure is the absolute variance of discrepant records, not a "
        "confirmed loss. The two exposures can describe the same transaction and must not be "
        "added together."
    )
    st.subheader("Discrepancies")
    figures = [
        (label(status), count(records[records["status"] == status]))
        for records, group in ((orders, "order"), (settlements, "settlement"))
        for status in STATUSES[group]
        if status != "MATCHED" and status not in PENDING
    ]
    figures += [
        ("Orphan payments", f"{daily['orphan_payment_count'].sum():,}"),
        ("Orphan settlements", f"{daily['orphan_settlement_count'].sum():,}"),
    ]
    show_figures(figures)
    st.caption("Orphan records are not affected by the provider filter.")


def show_charts(orders: pd.DataFrame, settlements: pd.DataFrame) -> None:
    st.header("Trends")
    left, right = st.columns(2)
    for column, title, records in (
        (left, "Discrepant orders per order date", orders),
        (right, "Discrepant payments per payment date", settlements),
    ):
        table = (
            discrepant(records)
            .groupby(["metric_date", "status"], as_index=False)["record_count"]
            .sum()
        )
        with column:
            show_chart(title, daily_status_chart(table), table)

    settled = settlements.groupby("metric_date", as_index=False)[
        ["expected_cents", "actual_cents"]
    ].sum()
    settled = settled.rename(columns={"expected_cents": "Expected", "actual_cents": "Actual"})
    exposure = pd.concat(
        [
            discrepant(records)
            .groupby("metric_date", as_index=False)["absolute_exposure_cents"]
            .sum()
            .assign(series=name)
            for name, records in (("Orders", orders), ("Settlements", settlements))
        ]
    ).rename(columns={"absolute_exposure_cents": "cents"})
    settled = settled.melt("metric_date", var_name="series", value_name="cents")
    left, right = st.columns(2)
    with left:
        show_chart(
            "Settlement per payment date",
            amount_chart(settled, ["Expected", "Actual"]),
            to_dollars(settled),
        )
        st.caption(
            "Recent payments are often not settled yet because their deadline has not passed."
        )
    with right:
        show_chart(
            "Exposure per date",
            amount_chart(exposure, ["Orders", "Settlements"]),
            to_dollars(exposure),
        )

    left, right = st.columns(2)
    distribution = (
        pd.concat([orders, settlements])
        .groupby(["reconciliation", "status"], as_index=False)["record_count"]
        .sum()
    )
    distribution["group"] = (
        distribution["reconciliation"].str.capitalize()
        + ": "
        + distribution["status"].map(label).str.lower()
    )
    with left:
        show_chart(
            "Records by status",
            ranked_bars(distribution, "group", "record_count", "Records", ",.0f"),
            distribution[["reconciliation", "status", "record_count"]],
        )
    with right:
        st.markdown("**Payment providers**")
        rows = [
            {
                "Provider": provider,
                "Payments": count(records),
                "Reconciliation rate": rate(records),
                "Pending": count(pending(records)),
                "Discrepant": count(discrepant(records)),
                "Exposure": dollars(discrepant(records)["absolute_exposure_cents"].sum()),
            }
            for provider, records in settlements.groupby("provider")
        ]
        st.dataframe(pd.DataFrame(rows), hide_index=True)


def show_details(
    run: PublishedRun, dates: tuple, providers: list[str], statuses: list[str]
) -> None:
    st.header("Investigation")
    kind, order_filter, payment_filter = st.columns(3)
    name = kind.selectbox("Records", list(VIEW_NAMES), format_func=VIEW_NAMES.get)
    is_orphan = name.startswith("orphan")
    order_id = order_filter.text_input("Order identifier").strip()
    payment_id = payment_filter.text_input("Payment identifier").strip()
    if not is_orphan and not statuses and not (order_id or payment_id):
        group = "order" if name == "order_reconciliation" else "settlement"
        statuses = [status for status in STATUSES[group] if status != "MATCHED"]
        st.caption(
            "Matched records are hidden. Select a status or enter an identifier to see them."
        )
    records, matches = run.details(
        name,
        dates,
        None if is_orphan or not statuses else statuses,
        providers or None,
        order_id,
        payment_id,
    )
    shown = f"the {ROW_LIMIT} largest of {matches:,}" if matches > ROW_LIMIT else f"{matches:,}"
    st.caption(
        f"Showing {shown} records, ordered by {label(DETAIL_VIEWS[name].rank_column).lower()}."
    )
    # The columns that explain a result come first, because the table is wider than the page.
    records.insert(1, "status", records.pop("status"))
    records.insert(2, "processed_at", run.snapshot.created_at)
    st.dataframe(to_dollars(records), hide_index=True)


def show_figures(figures: list[tuple[str, str]]) -> None:
    for start in range(0, len(figures), 4):
        for column, (name, value) in zip(st.columns(4), figures[start : start + 4], strict=False):
            column.metric(name, value)


def show_chart(title: str, chart: alt.Chart, table: pd.DataFrame) -> None:
    st.markdown(f"**{title}**")
    if table.empty:
        st.caption("No records match the filters.")
        return
    st.altair_chart(chart, width="stretch")
    with st.expander("Show as table"):
        st.dataframe(table, hide_index=True)


def daily_status_chart(table: pd.DataFrame) -> alt.Chart:
    present = [status for status in STATUS_COLORS if status in set(table["status"])]
    return (
        alt.Chart(table)
        .mark_bar(size=18, stroke="white", strokeWidth=1)
        .encode(
            x=alt.X("metric_date:T", title=None, axis=alt.Axis(format="%b %d", grid=False)),
            y=alt.Y("record_count:Q", title="Records"),
            color=alt.Color(
                "status:N",
                title=None,
                scale=alt.Scale(domain=present, range=[STATUS_COLORS[name] for name in present]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("metric_date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip("status:N", title="Status"),
                alt.Tooltip("record_count:Q", title="Records", format=","),
            ],
        )
        .properties(height=280)
    )


def amount_chart(table: pd.DataFrame, series: list[str]) -> alt.Chart:
    return (
        alt.Chart(table.assign(dollars=table["cents"] / 100))
        .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=60, filled=True))
        .encode(
            x=alt.X("metric_date:T", title=None, axis=alt.Axis(format="%b %d", grid=False)),
            y=alt.Y("dollars:Q", title="USD", axis=alt.Axis(format="~s")),
            color=alt.Color(
                "series:N",
                title=None,
                scale=alt.Scale(domain=series, range=[BLUE, ORANGE]),
                legend=alt.Legend(orient="top", symbolType="stroke", symbolStrokeWidth=2),
            ),
            # The dashes keep both lines visible where their values are nearly equal.
            strokeDash=alt.StrokeDash(
                "series:N", scale=alt.Scale(domain=series, range=[[1, 0], [6, 4]]), legend=None
            ),
            tooltip=[
                alt.Tooltip("metric_date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip("series:N", title="Series"),
                alt.Tooltip("dollars:Q", title="USD", format=",.2f"),
            ],
        )
        .properties(height=280)
    )


def ranked_bars(
    table: pd.DataFrame, category: str, value: str, title: str, number_format: str
) -> alt.LayerChart:
    base = alt.Chart(table).encode(
        y=alt.Y(f"{category}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=240)),
        x=alt.X(f"{value}:Q", title=title, axis=alt.Axis(format="~s")),
        tooltip=[
            alt.Tooltip(f"{category}:N", title="Group"),
            alt.Tooltip(f"{value}:Q", title=title, format=number_format),
        ],
    )
    labels = base.mark_text(align="left", dx=4).encode(
        text=alt.Text(f"{value}:Q", format=number_format)
    )
    return (base.mark_bar(size=16, color=BLUE, cornerRadiusEnd=4) + labels).properties(height=280)


def pending(records: pd.DataFrame) -> pd.DataFrame:
    return records[records["status"].isin(PENDING)]


def discrepant(records: pd.DataFrame) -> pd.DataFrame:
    return records[~records["status"].isin({"MATCHED", *PENDING})]


def count(records: pd.DataFrame) -> str:
    return f"{records['record_count'].sum():,}"


def rate(records: pd.DataFrame) -> str:
    matched = records.loc[records["status"] == "MATCHED", "record_count"].sum()
    due = matched + discrepant(records)["record_count"].sum()
    return f"{matched / due:.2%}" if due else "Nothing due"


def dollars(cents: int) -> str:
    """Format integer cents without converting the amount to floating point."""
    whole, fraction = divmod(abs(int(cents)), 100)
    return f"{'-' if cents < 0 else ''}${whole:,}.{fraction:02d}"


def to_dollars(records: pd.DataFrame) -> pd.DataFrame:
    """Replace cent columns with formatted amounts."""
    shown = records.copy()
    for column in records.columns:
        if column == "cents" or column.endswith("_cents"):
            shown[column] = records[column].map(dollars)
    return shown.rename(columns=lambda name: name.removesuffix("_cents"))


def label(name: str) -> str:
    return name.removesuffix("_cents").replace("_", " ").capitalize()


main()
