"""All times are aware. The API boundary normalizes them to UTC."""

from datetime import UTC, datetime
from typing import Annotated, Literal, Self

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    model_validator,
)

Timestamp = Annotated[AwareDatetime, AfterValidator(lambda t: t.astimezone(UTC))]
Identifier = Annotated[str, Field(min_length=1, max_length=80, pattern=r"^[a-zA-Z0-9_:.+-]+$")]
Level = Literal["L0", "L1", "L2", "normal"]
Policy = Literal["priority", "fifo"]


class Model(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, allow_inf_nan=False, str_strip_whitespace=True
    )


class Site(Model):
    tel_id: int = Field(gt=0, lt=2**53, strict=True)
    telescope: Identifier
    instrument: Identifier
    detector: Identifier
    filters: tuple[Identifier, ...] = Field(min_length=1)
    lon: float = Field(ge=-180, le=180)
    lat: float = Field(ge=-90, le=90)
    elevation_m: float
    max_sun_alt: float = Field(default=-12, ge=-90, le=0)
    max_alt: float = Field(default=85, gt=0, le=90)
    setup_s: float = Field(ge=0)
    readout_s: float = Field(ge=0)
    max_age_s: int = Field(default=30, gt=0)
    retry_s: int = Field(default=30, gt=0)
    policy: Policy = "priority"


class ObservationRequest(Model):
    request_id: Identifier
    target: str = Field(min_length=1, max_length=64)
    ra: float = Field(ge=0, lt=360)
    dec: float = Field(ge=-90, le=90)
    filter: Identifier
    exptime: float = Field(gt=0, le=7200)
    nframes: int = Field(gt=0, le=32767)
    samples: int = Field(default=1, gt=0, le=10000)
    cadence_s: int = Field(default=0, ge=0)
    allow_partial: StrictBool = False
    priority: int = Field(default=100, ge=0)
    level: Level = "normal"
    start: Timestamp
    end: Timestamp
    min_alt: float = Field(default=20, ge=0, lt=90)
    min_moon_sep: float = Field(default=0, ge=0, le=180)
    max_airmass: float = Field(default=3, ge=1)
    max_cloud_pct: float = Field(default=100, ge=0, le=100)

    @model_validator(mode="after")
    def valid(self) -> Self:
        if self.end <= self.start:
            raise ValueError("empty observation window")
        if self.target.lower() in {"daytime", "bad wearther"} or not self.target.isprintable():
            raise ValueError("reserved or invalid target name")
        if self.nframes * self.exptime > 86400:
            raise ValueError("sample exceeds one day")
        return self


class QueueItem(Model):
    qid: int
    request: ObservationRequest
    sample: int
    remaining: int
    ready_at: Timestamp
    planned_order: int | None = None
    planned_latest: Timestamp | None = None


class Conditions(Model):
    observed_at: Timestamp
    safe: StrictBool
    automatic: StrictBool
    idle: StrictBool
    cloud_pct: float = Field(ge=0, le=100)


class ObservationContext(Model):
    site: Site
    now: Timestamp
    conditions: Conditions | None


class Decision(Model):
    item: QueueItem | None = None
    reason: str
    retry_at: datetime | None = None


class Task(Model):
    dispatch_id: Identifier
    item: QueueItem


class TaskResult(Model):
    event_id: Identifier
    dispatch_id: Identifier
    task_id: Identifier | None = None
    status: Literal["COMPLETE", "INCOMPLETE"]
    actual_nframe: int = Field(ge=0, strict=True)
    ended_at: Timestamp
    released: StrictBool
    reason: str = Field(default="", max_length=200)
    result_ref: str | None = Field(default=None, max_length=240)
    phase: Identifier | None = None

    @model_validator(mode="after")
    def validate_task_id(self) -> Self:
        if self.task_id is None and not (
            self.status == "INCOMPLETE" and self.actual_nframe == 0 and self.reason == "NOT_STARTED"
        ):
            raise ValueError("missing AAOS task id")
        return self
