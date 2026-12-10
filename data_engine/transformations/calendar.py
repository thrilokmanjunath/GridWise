"""Calendar reference data: Portuguese public holidays and EU daylight-saving dates.

Holidays come from the ``holidays`` package (national holidays of Portugal, no
regional ones). The data is created as a small Spark DataFrame and broadcast-joined
onto daily tables."""
from __future__ import annotations

from datetime import date, timedelta

import holidays
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

HOLIDAY_SOURCE = "python-holidays package, country=PT (national holidays only)"


def portugal_holidays(years: range) -> dict[date, str]:
    return dict(holidays.country_holidays("PT", years=list(years)).items())


def holiday_frame(spark: SparkSession, years: range) -> DataFrame:
    rows = [(d, name) for d, name in sorted(portugal_holidays(years).items())]
    schema = T.StructType([T.StructField("date", T.DateType(), False),
                           T.StructField("holiday_name", T.StringType(), False)])
    return spark.createDataFrame(rows, schema)


def _last_sunday(year: int, month: int) -> date:
    d = date(year, month + 1, 1) - timedelta(days=1) if month < 12 else date(year, 12, 31)
    while d.weekday() != 6:
        d -= timedelta(days=1)
    return d


def dst_transition_days(years: range) -> list[dict]:
    """EU rule (applies to Portugal/Europe-Lisbon): clocks change at 01:00 UTC on the
    last Sunday of March (local 01:00 -> 02:00) and of October (local 02:00 -> 01:00)."""
    out = []
    for y in years:
        out.append({"date": _last_sunday(y, 3), "kind": "spring_forward",
                    "local_hour_affected": 1, "note": "local 01:00-02:00 does not exist"})
        out.append({"date": _last_sunday(y, 10), "kind": "fall_back",
                    "local_hour_affected": 1, "note": "local 01:00-02:00 occurs twice"})
    return out
