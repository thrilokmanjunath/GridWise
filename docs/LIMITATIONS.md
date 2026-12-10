# Limitations (stated plainly)

## Deployment
* **Single machine.** Spark runs in `local[4]` and HDFS is one NameNode and one DataNode
  with replication 1. Nothing here demonstrates fault tolerance across nodes, data locality
  across machines or horizontal scaling. Benchmarks compare strategies *on one machine*.
* The Hive metastore is embedded Derby: one writer, local only. A shared deployment would
  need a standalone metastore (for example on PostgreSQL).
* The Docker Compose file uses host networking, which works on Linux only. See `STATUS.md`
  for whether the app images were built and tested.
* No authentication. The API is meant to run on localhost for a demo. CORS is restricted to
  the configured dashboard origin, uploads are size-limited, and file names are sanitised,
  but there are no user accounts or roles.

## Data
* Meter identities, sectors and tariffs are unknown. All "group" analysis uses
  **synthetic** groups, labelled as such everywhere.
* Zero readings inside active windows cannot be told apart from outages or idle loads.
* The DST pattern explanation (zeros in spring, folded hours in autumn) is an inference
  from the data. The provider has not confirmed it.
* Holidays are Portuguese **national** holidays only. Regional holidays are not modelled.
* The official UCI file contains no invalid values. The rejection path is therefore shown
  with a labelled synthetic test fixture, not with real bad data.

## Forecasting
* Only `GRIDWISE_FORECAST_METERS` meters (default 8) get models, chosen deterministically.
  This is a sample to show the method, not a portfolio-wide forecast.
* There are no weather features. The dataset ships none, and joining an external weather
  source (with its own licence and station matching) was left out of scope. Temperature is the
  main known driver of demand, so the errors are higher than a weather-aware model would get.
* A "future" forecast beyond the end of the data only extends 24 h or 168 h past
  2015-01-01 and **cannot be checked**. It is labelled as such.
* Prediction intervals are empirical residual quantiles from validation. They assume errors
  in the test period look like validation errors, and the measured coverage is reported.
* SHAP values explain the **model**, not the physical system. A high SHAP value for
  `lag_168h` means the model relies on last week's value, not that last week causes today.

## Anomaly detection
* No labelled faults exist, so precision and recall **cannot be measured**. Alerts are
  "unusual consumption to investigate", never confirmed faults.
* Isolation Forest flags a fixed share (`contamination=0.002`) of each meter's days by
  construction.
* Rules compare against recent history (8 weeks for the hourly z-score, 4 weeks for baseload). Real regime changes (a new tenant, an
  extension) raise alerts for a while until the baseline catches up.

## Optimisation
* The simulator is a **what-if model**. It treats the chosen share of each hour's load as
  freely movable inside the allowed window and does not know which appliances or processes
  the load comes from.
* With no time-of-use tariff, shifting energy does not change cost. With an annual-average
  emission factor, shifting does not change emissions. The calculator says this instead of
  inventing a saving. Time-varying factors must be supplied with a source.
* No tariff or emission factors are bundled. The project looked for period-matched
  Portuguese factors (2011–2014) and found none it could cite reliably.

## Engineering
* The job runner is a subprocess per job with a SQLite registry. That is fine for one
  machine, but not a distributed scheduler.
* The serving mart is a copy. Until a job finishes, the dashboard shows the previous
  active dataset.
