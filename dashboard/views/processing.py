import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.components import api, ui

health = ui.page_header("Big Data Processing", "Lake storage, Spark job execution, partitioning and measured benchmarks.")
if not ui.require_ready(health):
    st.stop()
ds = health["active_dataset"]
st.caption(f"Lake: `{health['lake_root']}` ({health['lake_mode']} mode) · Spark master: `{health['spark_master']}`")
if health["spark_master"].startswith("local"):
    st.info("Deployment mode: single machine. Spark runs in local mode (driver and executor threads in one JVM); "
            "HDFS (when enabled) is a single NameNode + single DataNode. This demonstrates distributed APIs and "
            "execution plans, not multi-node scaling.")

t_runs, t_bench, t_spark, t_sql = st.tabs(["Pipeline runs & storage", "Benchmarks", "Spark execution", "Spark SQL / Hive"])

with t_runs:
    try:
        runs = api.get("/api/processing/runs")["runs"]
    except api.ApiFailure as e:
        api.show_error(e)
        runs = []
    if runs:
        run = runs[-1]
        st.markdown(f"#### Latest run · `{run['file']}`")
        rows = []
        for step, v in run.items():
            if isinstance(v, dict) and "seconds" in v:
                sp = v.get("spark", {})
                rows.append({"step": step, "seconds": v["seconds"], "jobs": sp.get("jobs"), "stages": sp.get("stages"),
                             "tasks": sp.get("tasks"), "input_records": sp.get("input_records"),
                             "shuffle_write_MB": round((sp.get("shuffle_write_bytes") or 0) / 1e6, 1),
                             "spill_disk_MB": round((sp.get("spill_disk_bytes") or 0) / 1e6, 1)})
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        stor = run.get("storage", {})
        st.markdown(f"#### Storage ({stor.get('filesystem', '?')})")
        lay = pd.DataFrame([{"layer": k, "MB": round(v["bytes"] / 1e6, 1), "files": v["files"], "path": v["path"]}
                            for k, v in stor.get("layers", {}).items()])
        st.dataframe(lay, hide_index=True, width="stretch")
        cap = stor.get("capacity", {})
        if "capacity_bytes" in cap:
            st.caption(f"File system capacity {cap['capacity_bytes']/1e9:,.1f} GB · used {cap['used_bytes']/1e9:,.2f} GB · "
                       f"remaining {cap['remaining_bytes']/1e9:,.1f} GB")
    else:
        st.info("No pipeline run recorded for the active dataset.")

with t_bench:
    if st.button("Run benchmark job", help="Runs all benchmark groups on the active dataset (several minutes)."):
        try:
            j = api.post("/api/processing/jobs", json={"job_type": "benchmark", "dataset_id": ds})
            st.success(f"Benchmark job `{j['job_id']}` submitted; results appear here when it finishes.")
        except api.ApiFailure as e:
            st.error(e.message)
    try:
        b = api.cached_get("/api/processing/benchmarks", ds)
    except api.ApiFailure as e:
        api.show_error(e)
        b = None
    if b:
        st.caption(f"{b['input_records']:,} input records · median of {b['repeats']} runs after 1 warm-up · "
                   f"master `{b['spark_master']}` · {b['environment_note']}")
        res = pd.DataFrame(b["results"])
        titles = {"1_format": "CSV vs Parquet: full-scan aggregation",
                  "1_format_single_column": "CSV vs Parquet: one-column sum (column pruning)",
                  "2_partition_one_month": "Partition layout: one-month query (partition pruning)",
                  "2_partition_one_meter": "Partition layout: one-meter query",
                  "2_partition_full_aggregation": "Partition layout: full aggregation",
                  "3_shuffle_partitions": "Shuffle partitions for meter x day aggregation (AQE off)",
                  "4_caching": "Three queries over the same subset: cached vs uncached",
                  "5_aggregation_strategy": "Daily totals from 15-min Silver vs hourly Gold"}
        for g, title in titles.items():
            sub = res[res["group"] == g]
            if sub.empty:
                continue
            st.markdown(f"##### {title}")
            c1, c2 = st.columns([3, 2])
            fig = go.Figure(go.Bar(x=sub["median_seconds"], y=sub["variant"], orientation="h",
                                   marker_color=ui.COLORS["consumption"],
                                   text=[f"{v:.2f}s" for v in sub["median_seconds"]], textposition="auto"))
            c1.plotly_chart(ui.layout(fig, 60 + 45 * len(sub)).update_xaxes(title_text="median seconds"),
                            width="stretch", theme="streamlit")
            cols = [c for c in ("variant", "median_seconds", "runs_seconds", "output_records", "storage_bytes",
                                "storage_files", "input_partitions", "cache_fill_seconds") if c in sub.columns]
            c2.dataframe(sub[cols], hide_index=True, width="stretch")
            with st.expander("Query plans"):
                for _, r in sub.iterrows():
                    st.markdown(f"**{r['variant']}**")
                    st.code(r["plan"], language="text")
        st.markdown("##### Storage size by layout")
        stor = pd.DataFrame([{"layout": k, "MB": v["bytes"] / 1e6, "files": v["files"]} for k, v in b["storage"].items()])
        st.dataframe(stor, hide_index=True)
        rc = b.get("repartition_coalesce")
        if rc:
            st.markdown(f"##### Repartition vs coalesce (meter_daily, initial partitions: {rc['initial_partitions']})")
            st.dataframe(pd.DataFrame(rc["variants"]).drop(columns=["plan"]), hide_index=True, width="stretch")
            with st.expander("Plans (repartition adds an Exchange = shuffle; coalesce does not)"):
                for v in rc["variants"]:
                    st.markdown(f"**{v['variant']}**")
                    st.code(v["plan"], language="text")

with t_spark:
    try:
        d = api.cached_get("/api/processing/spark-demo", ds)
    except api.ApiFailure as e:
        api.show_error(e)
        d = None
    if d:
        st.markdown(f"Spark {d['spark_version']} · master `{d['master']}` · default parallelism {d['default_parallelism']} · "
                    f"shuffle partitions {d['shuffle_partitions']} · AQE {d['adaptive_query_execution']}")
        st.caption(d["deployment_note"])
        st.markdown("**Executors (from Spark REST API)**")
        st.dataframe(pd.DataFrame(d["executors"]), hide_index=True, width="stretch")
        inp = d["input"]
        c = st.columns(4)
        c[0].metric("Input partitions", inp["partitions"])
        c[1].metric("Rows / partition (avg)", f"{inp['records_per_partition']['avg']:,.0f}")
        c[2].metric("Transformations defined in", f"{d['lazy_evaluation']['transformations_ms']:.1f} ms")
        c[3].metric("Action (count) took", f"{d['lazy_evaluation']['action_seconds']:.2f} s")
        st.caption(d["lazy_evaluation"]["explanation"])
        ex = d["action_execution"]
        if ex.get("available"):
            c = st.columns(5)
            c[0].metric("Jobs", ex["jobs"])
            c[1].metric("Stages", ex["stages"])
            c[2].metric("Tasks", ex["tasks"])
            c[3].metric("Shuffle write", f"{ex['shuffle_write_bytes']/1e6:,.1f} MB")
            c[4].metric("Input records", f"{ex['input_records']:,}")
            st.dataframe(pd.DataFrame(ex["top_stages"]), hide_index=True, width="stretch")
        st.markdown("**Physical plan (two-level aggregation)** · " + d["shuffle_explanation"])
        st.code(d["plans"]["two_level_aggregation_formatted"], language="text")
        c1, c2 = st.columns(2)
        c1.markdown("Narrow transformation (filter + select): no Exchange")
        c1.code(d["plans"]["narrow_filter_select"], language="text")
        c2.markdown("Wide transformation (groupBy): Exchange = shuffle")
        c2.code(d["plans"]["wide_groupby"], language="text")
        st.markdown("**RDD lineage** (basis of fault tolerance) · " + d["fault_tolerance"])
        st.code(d["lineage"], language="text")
        st.markdown("**Largest Silver files** (HDFS block size / replication)")
        st.dataframe(pd.DataFrame(d["storage_files_sample"]), hide_index=True, width="stretch")

with t_sql:
    try:
        q = api.cached_get("/api/processing/sql-samples", ds)
    except api.ApiFailure as e:
        api.show_error(e)
        q = None
    if q:
        st.markdown(f"Catalog implementation: `{q['catalog']}` · tables in `gridwise` database:")
        st.dataframe(pd.DataFrame(q["tables"]), hide_index=True)
        for item in q["queries"]:
            st.markdown(f"##### {item['name']}  ·  {item['seconds']:.2f} s")
            st.code(item["sql"], language="sql")
            st.dataframe(pd.DataFrame(item["rows"]), hide_index=True, width="stretch")
            with st.expander("Plan"):
                st.code(item["plan"], language="text")
