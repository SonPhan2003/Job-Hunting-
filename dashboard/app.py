"""Job Hunting Pipeline - Streamlit Dashboard.

Reads from PostgreSQL gold/silver tables built by dbt.
Run: streamlit run dashboard/app.py
"""

import os
import sys

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
from storage.postgres import upsert_job_application  # noqa: E402


# -- DB connection -----------------------------------------------------

@st.cache_resource
def get_engine():
    dsn = os.getenv("POSTGRES_DSN") or (
        f"postgresql://{os.getenv('POSTGRES_USER','jobpipeline')}"
        f":{os.getenv('POSTGRES_PASSWORD','jobpipeline')}"
        f"@{os.getenv('POSTGRES_HOST','localhost')}"
        f":{os.getenv('POSTGRES_PORT','5432')}"
        f"/{os.getenv('POSTGRES_DB','job_hunting')}"
    )
    return create_engine(dsn, pool_pre_ping=True)


@st.cache_data(ttl=300)
def load_silver() -> pd.DataFrame:
    q = """
        SELECT source, source_id, is_it_job, title, company, level, location, salary_raw,
               skills, posted_at, job_url, scraped_date
        FROM silver_jobs
        ORDER BY scraped_date DESC, title
    """
    with get_engine().connect() as conn:
        return pd.read_sql(text(q), conn)


@st.cache_data(ttl=300)
def load_job_applications() -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(
            text("SELECT source, source_id, status FROM job_applications"), conn
        )


@st.cache_data(ttl=300)
def load_hiring_trend() -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(
            text("SELECT * FROM gold_hiring_trend ORDER BY scraped_date"), conn
        )


# -- Page config -------------------------------------------------------

st.set_page_config(
    page_title="Job Hunting Pipeline",
    page_icon="💼",
    layout="wide",
)

st.title("💼 Job Hunting Data Pipeline")
st.caption("Data tu TopDev · Cap nhat moi ngay · Bronze → Silver → Gold")

search_query = st.text_input(
    label="",
    placeholder='🔍  Tim theo ten job, VD: Data Engineer, Python, Senior...',
    label_visibility="collapsed",
)

# -- Load data ---------------------------------------------------------

try:
    df_silver   = load_silver()
    df_trend    = load_hiring_trend()
    df_appstats = load_job_applications()
except Exception as e:
    st.error(f"Khong ket noi duoc database: {e}")
    st.info("Dam bao PostgreSQL dang chay: `docker compose up postgres -d`")
    st.stop()

df_silver["scraped_date"] = pd.to_datetime(df_silver["scraped_date"])

# -- Sidebar: checkbox declared first so is_it_job filter uses its value ------

with st.sidebar:
    st.header("🔍 Filters")
    show_all_industries = st.checkbox("Hien thi tat ca nganh (khong chi IT)", value=False)
    st.divider()

# Apply is_it_job filter before computing Level/Company dropdown options,
# so dropdowns only show values relevant to the active dataset.
if not show_all_industries:
    df_silver = df_silver[df_silver["is_it_job"] == True].copy()

# -- Sidebar: remaining filters (use filtered df_silver for option lists) -----

with st.sidebar:
    min_date = df_silver["scraped_date"].min().date()
    max_date = df_silver["scraped_date"].max().date()
    date_range = st.date_input(
        "Khoang thoi gian",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )

    all_levels = sorted(df_silver["level"].dropna().unique().tolist()) + ["Chua ro"]
    selected_levels = st.multiselect("Level", options=all_levels, default=all_levels)

    all_companies = ["(Tat ca)"] + sorted(
        df_silver["company"].dropna().unique().tolist()
    )
    selected_company = st.selectbox("Cong ty", options=all_companies)

    st.divider()
    st.caption("Cache tu refresh sau 5 phut")
    if st.button("🔄 Refresh data"):
        st.cache_data.clear()
        st.rerun()

# -- Apply filters -----------------------------------------------------

date_from, date_to = (
    date_range if len(date_range) == 2 else (date_range[0], date_range[0])
)

mask = (
    (df_silver["scraped_date"].dt.date >= date_from) &
    (df_silver["scraped_date"].dt.date <= date_to)
)
if selected_levels:
    level_mask = df_silver["level"].isin(selected_levels)
    if "Chua ro" in selected_levels:
        level_mask |= df_silver["level"].isna()
    mask &= level_mask
if selected_company != "(Tat ca)":
    mask &= df_silver["company"] == selected_company
if search_query.strip():
    mask &= df_silver["title"].str.contains(search_query.strip(), case=False, na=False)

df_filtered = df_silver[mask]

df_trend_f = df_trend[
    (pd.to_datetime(df_trend["scraped_date"]).dt.date >= date_from) &
    (pd.to_datetime(df_trend["scraped_date"]).dt.date <= date_to)
]

# -- Metric cards ------------------------------------------------------

c1, c2, c3, c4 = st.columns(4)

total_jobs      = len(df_filtered)
total_companies = df_filtered["company"].nunique()

all_skills_flat = [
    s for row in df_filtered["skills"].dropna()
    for s in (row if isinstance(row, list) else [])
    if s
]
unique_skills = len(set(all_skills_flat))
active_days   = df_filtered["scraped_date"].nunique()

c1.metric("📋 Tong so jobs",     total_jobs)
c2.metric("🏢 So cong ty",       total_companies)
c3.metric("🛠️ Ky nang unique",  unique_skills)
c4.metric("📅 Ngay co data",     active_days)

st.divider()

# -- 2x2 chart grid ----------------------------------------------------

col_left, col_right = st.columns(2)

# Top-left: Top skills
with col_left:
    st.subheader("🛠️ Top Skills duoc yeu cau")

    vc = pd.Series(all_skills_flat).value_counts().reset_index().head(15)
    vc.columns = ["skill", "job_count"]

    if not vc.empty:
        fig = px.bar(
            vc.sort_values("job_count"),
            x="job_count", y="skill",
            orientation="h",
            color="job_count",
            color_continuous_scale="Teal",
            labels={"job_count": "So jobs", "skill": ""},
        )
        fig.update_layout(
            coloraxis_showscale=False,
            margin=dict(l=0, r=10, t=10, b=0),
            height=380,
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Khong co data skills.")

# Top-right: Level donut
with col_right:
    st.subheader("📊 Phan bo theo Level")

    lvc = (
        df_filtered["level"].fillna("Unknown")
        .value_counts().reset_index()
    )
    lvc.columns = ["level", "job_count"]

    if not lvc.empty:
        fig = px.pie(
            lvc, names="level", values="job_count",
            hole=0.45,
            color_discrete_sequence=px.colors.qualitative.Set2,
        )
        fig.update_traces(textposition="outside", textinfo="percent+label")
        fig.update_layout(
            showlegend=True,
            margin=dict(l=0, r=0, t=10, b=0),
            height=380,
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Khong co data level.")

col_left2, col_right2 = st.columns(2)

# Bottom-left: Hiring trend
with col_left2:
    st.subheader("📈 Xu huong tuyen dung theo ngay")

    if not df_trend_f.empty:
        fig = px.line(
            df_trend_f,
            x="scraped_date", y="jobs_scraped",
            color="source", markers=True,
            labels={"jobs_scraped": "So jobs", "scraped_date": "Ngay", "source": "Nguon"},
            color_discrete_sequence=["#00C9A7"],
        )
        fig.update_layout(
            margin=dict(l=0, r=10, t=10, b=0),
            height=340,
            xaxis=dict(tickformat="%d/%m"),
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Khong co data trend cho khoang ngay nay.")

# Bottom-right: Top companies
with col_right2:
    st.subheader("🏢 Top cong ty dang tuyen")

    cvc = (
        df_filtered["company"].dropna()
        .value_counts().reset_index().head(12)
    )
    cvc.columns = ["company", "open_positions"]

    if not cvc.empty:
        fig = px.bar(
            cvc.sort_values("open_positions"),
            x="open_positions", y="company",
            orientation="h",
            color="open_positions",
            color_continuous_scale="Blues",
            labels={"open_positions": "So vi tri", "company": ""},
        )
        fig.update_layout(
            coloraxis_showscale=False,
            margin=dict(l=0, r=10, t=10, b=0),
            height=340,
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Khong co data cong ty.")

# -- Detail table ------------------------------------------------------

st.divider()
st.subheader(f"📋 Chi tiet jobs ({len(df_filtered)} ket qua)")

STATUS_OPTIONS = ["", "Da nop", "Khong phu hop"]

# Merge application status into filtered df
df_display = df_filtered[
    ["source", "source_id", "title", "company", "level", "location",
     "salary_raw", "skills", "posted_at", "job_url"]
].copy()

if not df_appstats.empty:
    df_display = df_display.merge(
        df_appstats[["source", "source_id", "status"]],
        on=["source", "source_id"],
        how="left",
    )
else:
    df_display["status"] = None

df_display["status"] = df_display["status"].fillna("")
df_display["skills"] = df_display["skills"].apply(
    lambda x: ", ".join(x) if isinstance(x, list) else ""
)
df_display["posted_at"] = pd.to_datetime(df_display["posted_at"]).dt.strftime("%d/%m/%Y")

# Keep source/source_id for change detection but hide from display columns
df_edit = df_display.rename(columns={
    "title": "Tieu de", "company": "Cong ty", "level": "Level",
    "location": "Dia diem", "salary_raw": "Luong", "skills": "Skills",
    "posted_at": "Ngay dang", "job_url": "Link", "status": "Trang thai",
})

edited = st.data_editor(
    df_edit[["Tieu de", "Cong ty", "Level", "Dia diem", "Luong", "Skills", "Ngay dang", "Link", "Trang thai"]],
    use_container_width=True,
    hide_index=True,
    column_config={
        "Link": st.column_config.LinkColumn("Link", display_text="🔗 Xem"),
        "Trang thai": st.column_config.SelectboxColumn(
            "Trang thai",
            options=STATUS_OPTIONS,
            required=False,
            width="small",
        ),
    },
    disabled=["Tieu de", "Cong ty", "Level", "Dia diem", "Luong", "Skills", "Ngay dang", "Link"],
    height=400,
    key="job_table",
)

# Detect changed rows and upsert
changed_mask = edited["Trang thai"] != df_edit["Trang thai"].values
changed_rows = df_edit[changed_mask]

if not changed_rows.empty:
    for idx in changed_rows.index:
        new_status = edited.loc[idx, "Trang thai"]
        upsert_job_application(
            source=df_display.loc[idx, "source"],
            source_id=df_display.loc[idx, "source_id"],
            status=new_status if new_status else None,
        )
    load_job_applications.clear()
    st.toast(f"Da luu trang thai cho {len(changed_rows)} job.", icon="✅")
