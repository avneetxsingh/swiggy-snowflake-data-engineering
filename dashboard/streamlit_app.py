import calendar

import altair as alt
import streamlit as st
from snowflake.snowpark.context import get_active_session


st.set_page_config(page_title="Swiggy Revenue", layout="wide")
session = get_active_session()


# Identifiers come from this list; filter values are passed as SQL parameters.
REPORTS = {
    "yearly": ("VW_YEARLY_REVENUE_KPIS", "YEAR"),
    "monthly": ("VW_MONTHLY_REVENUE_KPIS", "MONTH"),
    "daily": ("VW_DAILY_REVENUE_KPIS", "DAY"),
    "weekday": ("VW_DAY_REVENUE_KPIS", "DAY_NAME"),
    "restaurant": ("VW_MONTHLY_REVENUE_BY_RESTAURANT", "TOTAL_REVENUE DESC"),
}


@st.cache_data(ttl=60)
def load_report(report, year=None, month=None):
    view, ordering = REPORTS[report]
    filters = []
    params = []
    if year is not None:
        filters.append("YEAR = ?")
        params.append(year)
    if month is not None:
        filters.append("MONTH = ?")
        params.append(month)
    if report == "restaurant":
        filters.append("DELIVERY_STATUS = 'Delivered'")

    query = f"SELECT * FROM SWIGGY_DB.CONSUMPTION_SCH.{view}"
    if filters:
        query += " WHERE " + " AND ".join(filters)
    query += f" ORDER BY {ordering}"
    return session.sql(query, params=params).to_pandas()


def money(value):
    return f"₹{float(value):,.2f}"


st.title("Swiggy Revenue Dashboard")
st.caption("Delivered orders · Revenue is the sum of order-item subtotals")

yearly = load_report("yearly")
if yearly.empty:
    st.info("No delivered-order revenue is available yet.")
    st.stop()

years = [int(year) for year in yearly["YEAR"]]
selected_year = st.sidebar.selectbox("Year", years, index=len(years) - 1)
kpi = yearly.loc[yearly["YEAR"] == selected_year].iloc[0]

columns = st.columns(5)
columns[0].metric("Revenue", money(kpi["TOTAL_REVENUE"]))
columns[1].metric("Orders", int(kpi["TOTAL_ORDERS"]))
columns[2].metric("Avg / order", money(kpi["AVG_REVENUE_PER_ORDER"]))
columns[3].metric("Avg / item line", money(kpi["AVG_REVENUE_PER_ITEM"]))
columns[4].metric("Largest order", money(kpi["MAX_ORDER_VALUE"]))

monthly = load_report("monthly", selected_year)
monthly["MONTH_LABEL"] = monthly["MONTH"].map(lambda month: calendar.month_abbr[int(month)])
st.subheader(f"Monthly revenue · {selected_year}")
monthly_chart = alt.Chart(monthly).mark_bar(color="#ff5200").encode(
    x=alt.X("MONTH_LABEL:N", title="Month", sort=list(calendar.month_abbr)[1:]),
    y=alt.Y("TOTAL_REVENUE:Q", title="Revenue (₹)"),
    tooltip=["MONTH_LABEL:N", alt.Tooltip("TOTAL_REVENUE:Q", format=",.2f")],
)
st.altair_chart(monthly_chart, width="stretch")

months = [int(month) for month in monthly["MONTH"]]
selected_month = st.sidebar.selectbox(
    "Month", months, format_func=lambda month: calendar.month_name[month]
)
period = f"{calendar.month_name[selected_month]} {selected_year}"
daily = load_report("daily", selected_year, selected_month)
weekday = load_report("weekday", selected_year, selected_month)

left, right = st.columns(2)
with left:
    st.subheader(f"Daily revenue · {period}")
    chart = alt.Chart(daily).mark_line(point=True, color="#ff5200").encode(
        x=alt.X("DAY:O", title="Day"),
        y=alt.Y("TOTAL_REVENUE:Q", title="Revenue (₹)"),
        tooltip=["DAY:O", alt.Tooltip("TOTAL_REVENUE:Q", format=",.2f")],
    )
    st.altair_chart(chart, width="stretch")
with right:
    st.subheader(f"Revenue by weekday · {period}")
    chart = alt.Chart(weekday).mark_bar(color="#ff5200").encode(
        x=alt.X("DAY_NAME:N", title="Weekday", sort=["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]),
        y=alt.Y("TOTAL_REVENUE:Q", title="Revenue (₹)"),
        tooltip=["DAY_NAME:N", alt.Tooltip("TOTAL_REVENUE:Q", format=",.2f")],
    )
    st.altair_chart(chart, width="stretch")

st.subheader(f"Restaurant revenue · {period}")
restaurants = load_report("restaurant", selected_year, selected_month)[[
    "RESTAURANT_NAME", "TOTAL_REVENUE", "TOTAL_ORDERS",
    "AVG_REVENUE_PER_ORDER", "MAX_ORDER_VALUE",
]].rename(columns={
    "RESTAURANT_NAME": "Restaurant",
    "TOTAL_REVENUE": "Revenue (₹)",
    "TOTAL_ORDERS": "Orders",
    "AVG_REVENUE_PER_ORDER": "Avg / order (₹)",
    "MAX_ORDER_VALUE": "Largest order (₹)",
})
st.dataframe(restaurants, width="stretch", hide_index=True)

with st.expander("About the sample data"):
    st.write(
        "One source item refers to order 17, which is absent from the supplied order files. "
        "That item is retained in the clean table and excluded from these reports. "
        "The sample also contains menu/restaurant inconsistencies. The source values are preserved."
    )
