"""Pydantic request/response schemas (the API contract shared with the dashboard)."""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

PIPELINE_STEPS = Literal["bronze", "silver", "gold", "anomalies", "catalog", "sql_samples", "serving",
                         "forecast", "explain", "spark_demo", "benchmark"]


class ErrorBody(BaseModel):
    code: str
    message: str
    details: Any | None = None


class ErrorResponse(BaseModel):
    error: ErrorBody


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    environment: str
    lake_mode: str
    lake_root: str
    spark_master: str
    active_dataset: str | None
    serving_ready: bool
    checks: dict[str, Any]


class Dataset(BaseModel):
    model_config = ConfigDict(extra="ignore")
    dataset_id: str
    source_filename: str
    source_format: str
    sha256: str
    size_bytes: int
    uploaded_at: str
    status: str
    record_count: int | None = None
    bronze_path: str | None = None
    message: str | None = None
    schema_: dict | None = Field(default=None, alias="schema", serialization_alias="schema")
    source_metadata: dict | None = None
    is_active: bool = False


class JobRequest(BaseModel):
    job_type: Literal["pipeline", "benchmark"] = "pipeline"
    dataset_id: str = Field(pattern=r"^[A-Za-z0-9_\-]{1,64}$")
    steps: list[PIPELINE_STEPS] | Literal["full"] = "full"


class Job(BaseModel):
    model_config = ConfigDict(extra="ignore")
    job_id: str
    job_type: str
    dataset_id: str | None
    params: dict | None
    status: str
    created_at: str
    started_at: str | None = None
    finished_at: str | None = None
    error: str | None = None
    metrics: dict | None = None


class Page(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[dict]


class AlertStatusUpdate(BaseModel):
    status: Literal["open", "investigating", "explained", "confirmed_issue", "false_positive"]
    note: str | None = Field(default=None, max_length=1000)


class TariffBand(BaseModel):
    hours: list[int]
    price_per_kwh: float = Field(ge=0)


class TariffInput(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    currency: str = Field(min_length=3, max_length=3)
    valid_from: date
    valid_to: date
    source: str = Field(min_length=3, max_length=300)
    url: str = Field(pattern=r"^https?://")
    accessed: date
    energy_prices: dict[str, TariffBand]
    demand_charge_per_kw_month: float | None = Field(default=None, ge=0)
    assumptions: list[str] = []


class EmissionInput(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    kg_co2e_per_kwh: float = Field(ge=0, le=2)
    region: str
    period: str
    source: str = Field(min_length=3, max_length=300)
    url: str = Field(pattern=r"^https?://")
    accessed: date
    assumptions: list[str] = []


class SimulationRequest(BaseModel):
    scope: Literal["meter", "group"] = "meter"
    entity_id: str = Field(pattern=r"^[A-Za-z0-9_\-]{1,64}$")
    start_date: date
    end_date: date
    method: Literal["lp", "greedy"] = "lp"
    flexible_share: float = Field(0.2, gt=0, le=1)
    source_hours: list[int] = Field(default_factory=lambda: list(range(17, 22)))
    target_hours: list[int] = Field(default_factory=lambda: [0, 1, 2, 3, 4, 5, 13, 14, 15])
    prohibited_hours: list[int] = Field(default_factory=lambda: list(range(17, 22)))
    peak_cap_kw: float | None = Field(default=None, gt=0)
    max_added_kw: float | None = Field(default=None, gt=0)
    tariff: TariffInput | None = None
    emission_factor: EmissionInput | None = None

    @field_validator("source_hours", "target_hours", "prohibited_hours")
    @classmethod
    def _hours(cls, v: list[int]) -> list[int]:
        if any(h < 0 or h > 23 for h in v):
            raise ValueError("hours must be 0-23")
        return sorted(set(v))

    @model_validator(mode="after")
    def _period(self) -> "SimulationRequest":
        if self.end_date < self.start_date:
            raise ValueError("end_date must not be before start_date")
        if (self.end_date - self.start_date).days > 92:
            raise ValueError("simulation period is limited to 93 days")
        return self


class ForecastQuery(BaseModel):
    meter_id: str
    horizon_h: Literal[24, 168] = 24
    start: datetime | None = None
    end: datetime | None = None
