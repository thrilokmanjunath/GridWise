# Viva preparation: snippets you can run and explain

Start a shell with the project environment:

```bash
. .venv/bin/activate
python   # then:
```
```python
from data_engine.spark_session import build_spark
spark = build_spark("viva")
spark.sql("USE gridwise"); spark.sql("SHOW TABLES").show()
```

## Spark SQL (tables are registered in the Hive catalog by the `catalog` step)

```sql
-- 1. Partition pruning: only year=2014/month=1 directories are read.
EXPLAIN FORMATTED
SELECT meter_id, SUM(energy_kwh) AS kwh
FROM gridwise.silver_readings
WHERE year = 2014 AND month = 1 AND is_analysable
GROUP BY meter_id;
-- Look for "PartitionFilters: [isnotnull(year), (year = 2014), (month = 1)]"

-- 2. kW vs kWh: energy is summed, demand is maxed / averaged, never summed.
SELECT meter_id,
       SUM(energy_kwh)        AS energy_kwh,   -- kWh
       MAX(peak_kw)           AS peak_kw,      -- kW, 15-min peak
       AVG(avg_kw)            AS mean_kw       -- kW
FROM gridwise.meter_daily
WHERE date BETWEEN '2014-01-01' AND '2014-01-31'
GROUP BY meter_id ORDER BY energy_kwh DESC LIMIT 5;

-- 3. Window function: rank meters within each month.
SELECT meter_id, year, month, energy_kwh,
       RANK() OVER (PARTITION BY year, month ORDER BY energy_kwh DESC) AS rnk
FROM gridwise.meter_monthly WHERE year = 2014 AND month = 12
ORDER BY rnk LIMIT 5;

-- 4. Weekday vs weekend vs holiday (holiday = Portuguese national holidays).
SELECT CASE WHEN is_holiday THEN 'holiday' WHEN is_weekend THEN 'weekend' ELSE 'weekday' END AS day_type,
       AVG(energy_kwh) AS mean_daily_kwh, COUNT(*) AS meter_days
FROM gridwise.meter_daily GROUP BY 1;

-- 5. Data quality: how many readings carry each flag.
SELECT quality_flag, COUNT(*) FROM gridwise.silver_readings GROUP BY quality_flag;
```

## PySpark

```python
from pyspark.sql import functions as F
s = spark.table("gridwise.silver_readings")

# Lazy evaluation: nothing runs until an action.
q = s.filter("is_analysable").groupBy("meter_id").agg(F.sum("energy_kwh").alias("kwh"))
q.explain("formatted")       # physical plan: FileScan -> HashAggregate -> Exchange -> HashAggregate
q.orderBy(F.desc("kwh")).show(5)   # action -> job(s) appear in the Spark UI (http://localhost:4040)

# Partitions
print(s.rdd.getNumPartitions())
print(s.repartition(8, "meter_id").rdd.getNumPartitions())   # full shuffle
print(s.coalesce(2).rdd.getNumPartitions())                  # no shuffle, merges partitions

# Broadcast join (small dimension table): see BroadcastHashJoin in the plan
groups = spark.read.option("header", True).csv("reference/meter_groups.csv")
s.join(F.broadcast(groups), "meter_id").groupBy("group_id").agg(F.sum("energy_kwh")).explain()

# Caching
d = spark.table("gridwise.meter_daily").cache(); d.count()   # materialise
d.groupBy("meter_id").count().count()                        # now served from memory
d.unpersist()
```

## Questions to expect, and where the answer lives

| Question | Short answer | Evidence |
|---|---|---|
| Why Parquet over CSV? | Columnar, compressed, typed, with predicate/column pruning | `reports/BENCHMARKS.md` (measured) |
| What causes a shuffle here? | `groupBy` to meter/hour, window functions partitioned by meter, `repartition` | `spark_demo.json`, Spark UI stages |
| How do you avoid leakage in forecasting? | Features use only values ending at `t − H`; chronological split; selection on validation, final score on test | `tests/spark/test_features_leakage.py`, `forecasting/features` |
| How do you know the anomalies are right? | We don't: no labels exist. Alerts are investigation signals; we report counts, parameters and agreement between methods | `reports/ANOMALIES.md` |
| Is energy conserved in the optimiser? | Yes, an equality constraint per day, verified after solving (tolerance 1e-4 × the day's max kW) | `optimisation/simulator.py::verify_constraints`, tests |
| Is this a real cluster? | No: local mode + single-node HDFS; same code runs on a cluster by changing two config values | `LIMITATIONS.md` |
| Why is MT_003 forecast by a baseline? | Its load is a low base with rare spikes; no learned model beat seasonal naive on validation, so the baseline is kept | `reports/FORECASTING.md` |
