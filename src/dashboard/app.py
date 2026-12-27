"""Streamlit dashboard over the gold layer.

Run from the repository root, after the gold job (and evaluate) have run:
    streamlit run src/dashboard/app.py

It reads data/ by default; set UPI_DATA_DIR to point it somewhere else.
"""

import os
import sys
from datetime import date
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

# Streamlit runs this file as a script, so make "src." imports work from any folder.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.dashboard import data as gold  # noqa: E402

DATA_DIR = Path(os.environ.get("UPI_DATA_DIR", "data"))

# Colour follows the category everywhere: reconciliation is always blue,
# fraud always orange, data quality always aqua. Separate steps for dark mode.
PALETTE = {
    "light": {"Reconciliation": "#257de0", "Fraud": "#f47230", "Data quality": "#00b894", "rule": "#666666"},
    "dark": {"Reconciliation": "#338ced", "Fraud": "#e76624", "Data quality": "#00a888", "rule": "#9c9c9c"},
}
CHECK_NAMES = {
    "DEBITED_BUT_FAILED": "Debited but failed",
    "MISSING_SETTLEMENT": "Missing settlement",
    "AMOUNT_MISMATCH": "Amount mismatch",
    "DUPLICATE_APP_TXN": "Duplicate app record",
    "DUPLICATE_SETTLEMENT": "Duplicate settlement",
    "DUPLICATE_REFUND": "Duplicate refund",
    "ORPHAN_BANK_DEBIT": "Orphan bank debit",
    "VELOCITY": "Velocity burst",
    "HIGH_AMOUNT": "Unusually high amount",
    "ODD_HOURS": "Large payment at night",
    "MULE_ACCOUNT": "Mule account",
}
# Axis labels in lakh / crore instead of millions.
INR_AXIS = (
    "datum.value >= 1e7 ? format(datum.value / 1e7, '.2~f') + ' Cr'"
    " : datum.value >= 1e5 ? format(datum.value / 1e5, '.1~f') + ' L'"
    " : format(datum.value, ',.0f')"
)

st.set_page_config(page_title="UPI Reconciliation & Fraud", layout="wide")


def colours() -> dict:
    theme = getattr(getattr(st.context, "theme", None), "type", None)
    return PALETTE["dark" if theme == "dark" else "light"]


@st.cache_data(show_spinner="Loading gold tables...")
def load(data_dir: str, version: float) -> gold.GoldData:
    # version is only part of the cache key: a new gold run changes it.
    return gold.load_gold(Path(data_dir))


def bar_chart(frame: pd.DataFrame, measure: str, colour: str) -> alt.Chart:
    """Horizontal bars, one per check, sorted biggest first."""
    frame = frame.assign(
        check=frame["anomaly_type"].map(CHECK_NAMES).fillna(frame["anomaly_type"]),
        money=frame["amount_at_risk"].map(gold.format_inr),
    )
    is_money = measure == "amount_at_risk"
    return (
        alt.Chart(frame)
        .mark_bar(color=colour, cornerRadiusEnd=4, size=18)
        .encode(
            x=alt.X(
                f"{measure}:Q",
                title="INR at risk" if is_money else "Transactions flagged",
                axis=alt.Axis(labelExpr=INR_AXIS, tickCount=5) if is_money else alt.Axis(format=",d", tickCount=5),
            ),
            y=alt.Y("check:N", sort="-x", title=None, axis=alt.Axis(labelLimit=260)),
            tooltip=[
                alt.Tooltip("check:N", title="Check"),
                alt.Tooltip("flagged:Q", title="Flagged", format=","),
                alt.Tooltip("money:N", title="At risk"),
            ],
        )
        .properties(height=max(150, 42 * len(frame)))
    )


def trend_chart(frame: pd.DataFrame, palette: dict) -> alt.LayerChart:
    """Money at risk per day: one line per category, with a crosshair tooltip."""
    categories = list(gold.CATEGORY_LABELS.values())
    frame = frame.sort_values("txn_date").assign(day=lambda f: f["txn_date"].dt.strftime("%d %b"))
    days = list(dict.fromkeys(frame["day"]))  # one axis label per day, in date order
    colour = alt.Color(
        "category:N",
        scale=alt.Scale(domain=categories, range=[palette[c] for c in categories]),
        legend=alt.Legend(orient="top", title=None),
    )
    x = alt.X("day:O", sort=days, title=None, axis=alt.Axis(labelAngle=0, grid=False))
    y = alt.Y("amount_at_risk:Q", title="INR at risk", axis=alt.Axis(labelExpr=INR_AXIS))
    base = alt.Chart(frame).encode(x=x)
    lines = base.mark_line(strokeWidth=2).encode(y=y, color=colour)
    points = base.mark_point(size=70, filled=True, opacity=1).encode(y=y, color=colour)
    hover = alt.selection_point(
        fields=["day"], nearest=True, on="pointerover", empty=False, clear="pointerout"
    )
    crosshair = (
        base.transform_pivot("category", value="amount_at_risk", groupby=["day"])
        .mark_rule(color=palette["rule"], strokeWidth=1)
        .encode(
            opacity=alt.condition(hover, alt.value(0.7), alt.value(0)),
            tooltip=[alt.Tooltip("day:O", title="Date")]
            + [alt.Tooltip(f"{c}:Q", title=c, format=",.0f") for c in categories],
        )
        .add_params(hover)
    )
    # Name each line at its right end, so the reader does not need the legend.
    names = (
        base.transform_filter(alt.datum.day == days[-1])
        .mark_text(align="left", dx=10, fontSize=12, color=palette["rule"])
        .encode(y=y, text="category:N")
    )
    return alt.layer(lines, points, crosshair, names).properties(
        height=300, padding={"left": 5, "top": 5, "right": 100, "bottom": 5}
    )


def show_data(frame: pd.DataFrame, label: str = "Show data") -> None:
    with st.expander(label):
        st.dataframe(frame, hide_index=True, width="stretch")


# ---------------------------------------------------------------- page

st.title("UPI Reconciliation & Fraud Monitor")
st.caption(
    "Synthetic data from this project's generator. No real customers, banks or apps. "
    "Built by the bronze → silver → gold PySpark pipeline."
)

try:
    data = load(str(DATA_DIR), gold.data_version(DATA_DIR))
except FileNotFoundError as error:
    st.error(f"No gold data yet: {error}")
    st.code(
        "python -m src.pipeline.bronze\npython -m src.pipeline.silver\n"
        "python -m src.pipeline.gold\npython -m src.pipeline.evaluate",
        language="bash",
    )
    st.stop()

palette = colours()
first_day = data.daily_summary["txn_date"].min().date()
last_day = data.daily_summary["txn_date"].max().date()

# Filters, in one row above everything they control.
filters = st.container(horizontal=True, gap="medium")
picked = filters.date_input(
    "Transaction dates", (first_day, last_day), min_value=first_day, max_value=last_day,
    width=260,
)
start, end = (picked[0], picked[-1]) if isinstance(picked, tuple) and picked else (first_day, last_day)
measure_label = filters.segmented_control(
    "Rank checks by", ["Money at risk", "Transactions flagged"], default="Money at risk",
    width="content",
)
measure = "flagged" if measure_label == "Transactions flagged" else "amount_at_risk"

exceptions = gold.filter_by_date(data.exceptions, "txn_date", start, end)
summary = gold.filter_by_date(data.daily_summary, "txn_date", start, end)
quarantine = gold.filter_by_date(data.quarantine, "date", start, end)
kpi = gold.headline(exceptions, summary)


def tile(label: str, value: str, note: str, help_text: str) -> None:
    """One KPI tile: the number, and a line of context under it."""
    with st.container(border=True, width=250):
        st.metric(label, value, help=help_text)
        st.caption(note)


with st.container(horizontal=True, gap="small"):  # tiles wrap onto a new line on small screens
    tile("Transactions", gold.format_count(kpi["transactions"]),
         f"{gold.format_inr(kpi['successful_amount'])} in successful payments",
         "App transactions that passed data quality checks.")
    tile("Revenue leakage", gold.format_inr(kpi["leakage_amount"]),
         f"{gold.format_count(kpi['recon_exceptions'])} reconciliation exceptions",
         "Money lost or owed because the app, bank and settlement records disagree.")
    tile("Fraud exposure", gold.format_inr(kpi["fraud_exposure"]),
         f"{gold.format_count(kpi['fraud_alerts'])} fraud alerts",
         "Total value of payments that triggered a fraud rule.")
    tile("Rows quarantined", gold.format_count(gold.quarantined_rows(quarantine)),
         f"{gold.format_count(quarantine['reason'].nunique())} distinct reasons",
         "Rows that failed data quality rules and were kept out of the pipeline.")

tab_overview, tab_recon, tab_fraud, tab_dq, tab_accuracy, tab_explore = st.tabs(
    ["Overview", "Reconciliation", "Fraud", "Data quality", "Detection accuracy", "Exceptions"]
)

with tab_overview:
    st.subheader("Money at risk per day")
    daily = gold.daily_money(exceptions, start, end)
    st.altair_chart(trend_chart(daily, palette), width="stretch")
    show_data(
        daily.pivot(index="txn_date", columns="category", values="amount_at_risk")
        .reset_index()
        .assign(txn_date=lambda f: f["txn_date"].dt.date)
    )

with tab_recon:
    st.subheader("Where the money leaks")
    st.caption(
        "Each check compares the app, bank and settlement records for the same payment (RRN)."
    )
    recon = gold.by_check(exceptions, "RECON")
    if recon.empty:
        st.info("No reconciliation exceptions in this period.")
    else:
        st.altair_chart(bar_chart(recon, measure, palette["Reconciliation"]), width="stretch")
        show_data(recon)

with tab_fraud:
    st.subheader("Fraud alerts by rule")
    fraud = gold.by_check(exceptions, "FRAUD")
    if fraud.empty:
        st.info("No fraud alerts in this period.")
    else:
        st.altair_chart(bar_chart(fraud, measure, palette["Fraud"]), width="stretch")
        show_data(fraud)
    st.subheader("Users to review first")
    st.caption("Ranked by number of fraud alerts, then by money involved.")
    st.dataframe(
        gold.top_payers(exceptions),
        hide_index=True,
        width="stretch",
        column_config={
            "payer_vpa": "User (VPA)",
            "alerts": st.column_config.NumberColumn("Alerts", format="%d"),
            "rules": "Rules triggered",
            "exposure": st.column_config.NumberColumn("Exposure (INR)", format="%.2f"),
            "last_seen": st.column_config.DateColumn("Last alert", format="DD MMM YYYY"),
        },
    )

with tab_dq:
    st.subheader("Why rows were quarantined")
    st.caption(
        "Silver repairs what it safely can (extra spaces, wrong case, an 'Rs.' prefix) "
        "and quarantines the rest, with the reason attached."
    )
    reasons = gold.quarantine_reasons(quarantine)
    if reasons.empty:
        st.info("No quarantined rows in this period.")
    else:
        dq = reasons.assign(label=reasons["source"] + " · " + reasons["reason"])
        chart = (
            alt.Chart(dq)
            .mark_bar(color=palette["Data quality"], cornerRadiusEnd=4, size=18)
            .encode(
                x=alt.X("rows:Q", title="Rows quarantined", axis=alt.Axis(format=",d")),
                y=alt.Y("label:N", sort="-x", title=None, axis=alt.Axis(labelLimit=320)),
                tooltip=[
                    alt.Tooltip("source:N", title="Source"),
                    alt.Tooltip("reason:N", title="Reason"),
                    alt.Tooltip("rows:Q", title="Rows", format=","),
                ],
            )
            .properties(height=max(150, 42 * len(dq)))
        )
        st.altair_chart(chart, width="stretch")
        show_data(reasons)

with tab_accuracy:
    st.subheader("How well the checks work")
    st.caption(
        "The generator plants known problems and writes an answer key. evaluate.py compares "
        "the pipeline's findings with it. The pipeline itself never sees the answer key. "
        "These scores cover all dates; the date filter does not apply."
    )
    if data.evaluation is None:
        st.info("No scores yet. Run `python -m src.pipeline.evaluate`.")
    else:
        scores = data.evaluation
        overall = scores[scores["anomaly_type"] == "ALL_RECON_AND_FRAUD"]
        if not overall.empty:
            row = overall.iloc[0]
            col_p, col_r, col_fp = st.columns(3)
            col_p.metric("Precision", f"{row['precision']:.1%}", border=True,
                         help="When the pipeline raises an alert, how often it is right.")
            col_r.metric("Recall", f"{row['recall']:.1%}", border=True,
                         help="Of all planted problems, how many the pipeline caught.")
            col_fp.metric("False alarms", gold.format_count(int(row["false_positives"])), border=True)
        per_check = scores[scores["anomaly_type"] != "ALL_RECON_AND_FRAUD"].assign(
            check=lambda f: f["anomaly_type"].map(CHECK_NAMES).fillna(f["anomaly_type"])
        )
        st.dataframe(
            per_check[["anomaly_category", "check", "true_positives", "false_positives",
                       "false_negatives", "precision", "recall"]],
            hide_index=True,
            width="stretch",
            column_config={
                "anomaly_category": "Type",
                "check": "Check",
                "true_positives": st.column_config.NumberColumn("Caught", format="%d"),
                "false_positives": st.column_config.NumberColumn("False alarms", format="%d"),
                "false_negatives": st.column_config.NumberColumn("Missed", format="%d"),
                "precision": st.column_config.ProgressColumn("Precision", min_value=0, max_value=1, format="%.3f"),
                "recall": st.column_config.ProgressColumn("Recall", min_value=0, max_value=1, format="%.3f"),
            },
        )

with tab_explore:
    st.subheader("Exception details")
    pick_checks, search = st.columns([3, 2])
    checks = pick_checks.multiselect(
        "Checks", sorted(exceptions["anomaly_type"].unique()), format_func=lambda c: CHECK_NAMES.get(c, c),
        placeholder="All checks",
    )
    text = search.text_input("Search RRN or VPA", placeholder="e.g. 4012... or user123@okbank")
    rows = exceptions
    if checks:
        rows = rows[rows["anomaly_type"].isin(checks)]
    if text.strip():
        needle = text.strip().lower()
        rows = rows[
            rows["rrn"].str.contains(needle, case=False, na=False)
            | rows["payer_vpa"].str.lower().str.contains(needle, na=False)
            | rows["payee_vpa"].str.lower().str.contains(needle, na=False)
        ]
    columns = ["txn_date", "category", "anomaly_type", "rrn", "payer_vpa", "payee_vpa",
               "merchant_id", "amount", "amount_at_risk", "details"]
    table = rows[columns].sort_values(["txn_date", "amount_at_risk"], ascending=[True, False])
    st.caption(f"{gold.format_count(len(table))} rows")
    st.dataframe(
        table.head(5_000),
        hide_index=True,
        width="stretch",
        column_config={
            "txn_date": st.column_config.DateColumn("Date", format="DD MMM YYYY"),
            "category": "Type",
            "anomaly_type": "Check",
            "rrn": "RRN",
            "payer_vpa": "Payer VPA",
            "payee_vpa": "Payee VPA",
            "merchant_id": "Merchant",
            "details": "Why it was flagged",
            "amount": st.column_config.NumberColumn("Amount (INR)", format="%.2f"),
            "amount_at_risk": st.column_config.NumberColumn("At risk (INR)", format="%.2f"),
        },
    )
    if len(table) > 5_000:
        st.caption("Showing the first 5,000 rows. Download the CSV for all of them.")
    st.download_button(
        "Download as CSV",
        table.assign(txn_date=table["txn_date"].dt.date).to_csv(index=False),
        file_name=f"exceptions_{start}_{end}.csv",
        mime="text/csv",
    )
