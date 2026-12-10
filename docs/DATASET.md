# Dataset documentation

## Source

| Item | Value |
|---|---|
| Name | ElectricityLoadDiagrams20112014 |
| Publisher | UCI Machine Learning Repository |
| URL | https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014 |
| DOI | 10.24432/C58C86 |
| Licence | CC BY 4.0 (attribution required, which this document and the dashboard provide) |
| File used | `LD2011_2014.txt` from the official zip, 710,998,915 bytes, sha256 `d51565f2…124b` (recorded in the Bronze manifest) |
| Download date | 2026-12-09 |

The dataset's own description says the readings are from 370 clients of a Portuguese
electricity provider, in kW per 15 minutes, with timestamps in Portuguese time. The client
identities, sectors and tariffs are **not** published. GRIDWISE therefore claims nothing
about who the meters are, and it does not use real prices or real customer segments.

## Measured facts (from GRIDWISE's own Silver step on the full file)

From `var/serving/ds_uci_full/quality_report.json`:

| Quantity | Value |
|---|---|
| Source rows (wide layout) | 140,256 |
| Meters (columns) | 370 (`MT_001` … `MT_370`) |
| Long readings after unpivot | 51,894,720 (= 140,256 × 370) |
| Rejected readings | 0 (no unparsable, negative, off-grid or duplicate values in the official file) |
| First / last interval end | 2011-01-01 00:15 / 2015-01-01 00:00 |
| Interval | 15 minutes, continuous grid, no missing timestamps |
| Meters starting late (leading zeros > 1 day) | 212 |
| Meters ending early (trailing zeros > 1 day) | 2 |
| Readings flagged `pre_commissioning` | 9,958,262 |
| Readings flagged `post_decommissioning` | 80,952 |
| Zero readings inside active windows (kept, flagged `zero_reading`) | 416,083 |
| Readings flagged `dst_transition_hour` | 9,568 |
| Analysable readings | 41,855,506 |
| Total energy in Silver | 6,857,008,633 kWh (≈ 6.86 TWh over 4 years, 370 meters) |

**The validation code is exercised by the test fixture, not by the UCI file.** The official
file is clean at the value level, so the rejected-records table is empty for it. The
synthetic fixture in `tests/fixtures.py` (clearly labelled test-only) injects a duplicate
row, an unparsable value, a negative value and an off-grid timestamp. The Spark tests then
check that each one is rejected with the right reason.

## Units: kW vs kWh

* The source value is **average demand in kW over the 15-minute interval** (`demand_kw`).
* Energy per interval is `energy_kwh = demand_kw × 0.25 h`.
* An hourly row's `avg_kw` is the mean of its four interval demands. Its `energy_kwh` is
  their sum, which numerically equals `avg_kw × 1 h`.
* **Peak demand** (`peak_kw`) is the maximum 15-minute `demand_kw`. Hourly peaks are the
  highest hourly `avg_kw`, and are lower by construction. Every table says which one it holds.
* Gold totals are checked against Silver. All Gold tables match the Silver energy total to
  within a relative difference of 1.2 × 10⁻¹² (`gold_meta.json → energy_conservation`).

## Timestamp convention

* Each source timestamp labels the **end** of its interval: `2011-01-01 00:15` covers
  00:00–00:15. Silver keeps `interval_end`. Hourly Gold uses `hour_start = floor(interval_end − 15 min)`,
  so an interval is never pushed into the next hour.
* Values are stored as local wall-clock time. Spark runs with session time zone UTC and the
  JVM is pinned to UTC, so no implicit conversion shifts them.

## Data-quality findings

### Late-starting meters
212 of 370 meters report zeros for more than a day at the start of the series. These are
treated as *not yet commissioned* (`pre_commissioning`) and left out of averages, baseload,
anomaly detection and forecasting. Their zeros count neither as consumption nor as outages.

### Daylight-saving transitions (finding from this project)
The series is a continuous 15-minute grid with no DST gap or duplicate. GRIDWISE measured
what happens in the hour that does not exist (spring) or happens twice (autumn), comparing
it with the same hour one week earlier:

| Date | Kind | Zero share in DST hour | Zero share week before | Mean kW DST hour | Mean kW week before |
|---|---|---|---|---|---|
| 2011-03-27 | spring | 1.4 % | 0.0 % | 436.5 | 431.7 |
| 2011-10-30 | autumn | 0.0 % | 0.0 % | 420.5 | 457.2 |
| 2012-03-25 | spring | 47.6 % | 0.1 % | 102.8 | 361.8 |
| 2012-10-28 | autumn | 1.1 % | 0.8 % | 629.4 | 361.6 |
| 2013-03-31 | spring | 46.6 % | 0.6 % | 105.0 | 357.8 |
| 2013-10-27 | autumn | 0.9 % | 1.2 % | 626.0 | 368.3 |
| 2014-03-30 | spring | 51.4 % | 0.5 % | 91.1 | 338.9 |
| 2014-10-26 | autumn | 0.8 % | 1.0 % | 626.0 | 384.3 |

Interpretation, observed for 2012–2014 and not for 2011:

* In spring about half the meter readings in the missing hour are zero.
* In autumn the repeated hour carries about 1.6–1.7× normal demand, which looks like two
  hours folded into one slot.

The 2011 transitions do not show the pattern, which may mean the provider changed its
processing after 2011. That is a hypothesis, not a confirmed explanation.

Handling: the readings are flagged `dst_transition_hour` and get `demand_reliable = false`.
They are **kept in energy totals**, which keeps energy conserved, and **excluded** from peak
demand, baseload, anomaly baselines and forecast targets.

### Zero readings inside active windows
416,083 zeros fall inside active windows. They are kept and flagged `zero_reading`, because
without metadata nobody can tell an outage from a meter with no load. The anomaly
"sudden drop" rule may flag them, always as an *investigation* signal.

## Derived (non-source) data

| Data | Nature | Where used |
|---|---|---|
| Public holidays | `holidays` Python package, Portugal national holidays only | daily tables, anomaly context, patterns |
| Meter groups (`G01` … `G10`, 37 meters each) | **SYNTHETIC** deterministic assignment, `is_synthetic=true` in `reference/meter_groups.csv` | group tables, dashboard group filter, both labelled synthetic |
| Dev subset `LD2011_2014_dev20.txt` | first 20 meters of the real file, unchanged | fast development runs |
| Test fixture | synthetic, generated in tests only | automated tests only |

No tariff or emission factor is bundled. The impact calculator asks the user for a factor
together with its source, and refuses to compute cost or CO₂ without one (see `LIMITATIONS.md`).
