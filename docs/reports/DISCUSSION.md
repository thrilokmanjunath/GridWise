# Discussion of the measured results

This is the only hand-written report. Every number below is quoted from the generated
reports in this folder (full UCI dataset `ds_uci_full`, 370 meters, 51.9 M readings, run on
2026-12-09 on one 4-vCPU / 15 GB machine). If the pipeline is rerun, regenerate the reports
and check that these statements still hold.

## Spark benchmarks (`BENCHMARKS.md`)

1. **CSV vs Parquet.** The same data takes 3,796 MB as CSV and 210 MB as unpartitioned
   Parquet, about 18× less. A full aggregation runs 11.7× faster on Parquet (2.13 s vs
   24.9 s). A single-column sum runs 58× faster (0.39 s vs 23.0 s), because Parquet reads
   only that column while CSV must parse every line. This is the clearest result in the
   project.
2. **Partition layout depends on the query.**
   * One-meter query: partitioning by `meter_id` is fastest (0.09 s), and the `year/month`
     layout is the slowest (1.33 s).
   * One-month query: the `year/month` layout is fastest (0.26 s) and partitioning by meter
     is the slowest (1.49 s). Each layout wins only when the filter matches its partition column.
   * The `year/month` layout beats unpartitioned Parquet on the month query by only 0.31 →
     0.26 s. A likely reason (not verified) is that the unpartitioned files are written in
     time order, so Parquet row-group min/max statistics already let Spark skip most row groups.
   * Partitioning by meter produces 370 directories and is 75 % larger on disk (366 vs 210 MB)
     because each meter's file compresses on its own.
   * The project keeps `year/month` for Silver because most queries are time-bounded, and
     serves per-meter reads from the meter-partitioned serving mart.
3. **Shuffle partitions (AQE off).** 4 partitions was fastest (3.47 s) and 200 the slowest
   (4.47 s, +29 %). With 4 cores and a few hundred MB of shuffle data, more partitions mainly
   add task scheduling and small-file overhead. The default of 200 suits clusters, not this
   machine. The project uses 16 with AQE on, which lets Spark coalesce partitions at run time.
4. **Caching gave no benefit here: 1.59 s cached vs 1.58 s uncached** for three queries over
   the 2014 subset, plus a 9.3 s one-off cost to fill the cache. Parquet on a local disk is
   already fast to scan for three cheap aggregations, and the OS page cache serves repeat
   reads. Caching pays off when a DataFrame is expensive to *compute* (joins, windows) and
   reused many times. This result is reported as measured, not tuned to show a speed-up.
5. **Pre-aggregation.** Daily totals from hourly Gold take 1.35 s, against 3.91 s from
   15-minute Silver (2.9×), because there are 4× fewer rows to read and group. This is why the
   Gold layer exists.
6. **repartition vs coalesce.**
   * `repartition(32)` performs a full shuffle and writes 32 evenly sized files (about 1 MB
     each, 4.95 s).
   * `coalesce(2)` merges partitions without a shuffle (1.13 s) but produces uneven files
     (9.3 MB and 14.8 MB).
   * `repartition(4, 'year')` hashes 4 years into 4 partitions, but one partition ended up
     almost empty (1,873 bytes), which shows hash skew.

## Pipeline cost (`PIPELINE_METRICS.md`)

* Silver is the most expensive step (604 s). It unpivots 140 k × 370 into 51.9 M rows,
  classifies them and writes Parquet. Its shuffles spilled 1.9 GB to disk with 6 GB driver
  memory. Gold took 203 s and spilled 1.2 GB.
* No task failed in any step.

## Forecasting (`FORECASTING.md`)

* A learned model was selected for **12 of 16** meter-horizon pairs. The other 4 keep a
  baseline, because no learned model beat it on validation:
  * MT_003 at both horizons: a near-constant load, seasonal naive MAE 0.01 kW.
  * MT_040 at both horizons.
* Where a learned model was chosen, test MAE was 3.5 %–33.7 % lower than the best baseline
  (chosen on validation). Examples: MT_155 at 168 h −33.7 %; MT_139 at 24 h only −3.5 %.
* 80 % prediction intervals covered between 67 % and 85 % of test hours for the
  non-constant meters. MT_362 (67–70 %) and MT_231 (74–77 %) are under-covered, so their
  intervals are too narrow.
* Test residuals have lag-1 autocorrelation of 0.59–0.85, so errors come in runs. A model
  with more recent information, or weather data, could do better. See `LIMITATIONS.md`.

## Anomalies (`ANOMALIES.md`)

* 24,392 alerts over 370 meters and 4 years, from four methods. With no fault labels the
  only internal check is agreement between methods. The largest overlaps are
  hourly z-score + overnight excess (1,574 meter-days) and baseload shift + z-score +
  overnight excess (1,050 meter-days).
* Isolation Forest flags a fixed share of days by construction (contamination 0.002), so its
  counts say nothing about how common anomalies really are.

## Optimisation (`OPTIMISATION.md`)

* For the portfolio load of 2014-12-01 … 07 (peak 264,121 kW), shifting up to 5 % of the
  17:00–22:00 load cuts the weekly peak by 5.0 %. At 10 % the cut is 6.5 %, and 20 % adds
  nothing more: the target hours fill up to the new peak level, so extra flexibility cannot
  lower it further.
* Total energy is unchanged in every scenario (difference 0.00 kWh).
* The 90 %-of-peak cap was not reachable on any of the 7 days, and it is reported as unmet.
* The greedy method reaches the same peaks but, without a cap, moves 2.1–4.6× more energy than the LP
  (for example 1.71 GWh vs 0.37 GWh at 20 %). The LP's second objective is to minimise
  shifted energy.
