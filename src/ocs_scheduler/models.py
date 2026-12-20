"""All times are aware. The API boundary normalizes them to UTC."""

from datetime import UTC, datetime
from typing import Annotated, Literal, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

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
    tel_id: int = Field(gt=0, lt=2**32, strict=True)
    telescope: Identifier
    instrument: Identifier
    detector: Identifier
    modes: tuple[Literal["image", "spectral"], ...] = ("image",)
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
    timezone: str = "Asia/Shanghai"
    night_boundary_hour: int = Field(default=12, ge=0, lt=24)
    nside: int = Field(default=1024, ge=1, le=8192)
    urgency_step_s: int = Field(default=600, gt=0)
    max_retries: int = Field(default=1, ge=0)
    station_socket: str | None = None

    @model_validator(mode="after")
    def valid(self) -> Self:
        if self.nside & (self.nside - 1):
            raise ValueError("nside must be a power of two")
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("unknown timezone") from exc
        return self


class ObservationRequest(Model):
    request_id: Identifier
    revision: int = Field(default=1, ge=1)
    alert_id: Identifier | None = None
    alert_received_at: Timestamp | None = None
    category: (
        Literal["survey", "td-survey", "ToO", "follow-up", "private", "calibration", "engineering"]
        | None
    ) = None
    mode: Literal["image", "spectral"] = "image"
    mag_lim: float | None = None
    target: str = Field(min_length=1, max_length=64)
    ra: float = Field(ge=0, lt=360)
    dec: float = Field(ge=-90, le=90)
    filter: Identifier
    exptime: float = Field(gt=0, le=7200)
    nframes: int = Field(gt=0, le=32767)
    samples: int = Field(default=1, gt=0, le=10000)
    cadence_s: int = Field(default=0, ge=0)
    allow_partial: StrictBool = False
    priority: int = Field(default=10, ge=0, le=99)
    level: Level = "normal"
    start: Timestamp
    end: Timestamp | None = None
    min_alt: float = Field(default=30, ge=0, lt=90)
    min_moon_sep: float = Field(default=45, ge=0, le=180)
    max_airmass: float = Field(default=2, ge=1)
    max_moon_phase: float = Field(default=1, ge=0, le=1)
    max_cloud_pct: float = Field(default=100, ge=0, le=100)

    @model_validator(mode="before")
    @classmethod
    def cadence_hours(cls, data):
        if isinstance(data, dict) and "cadence" in data:
            data = data.copy()
            hours = data.pop("cadence")
            if "cadence_s" in data or type(hours) not in (int, float):
                raise ValueError("specify either cadence hours or cadence_s")
            data["cadence_s"] = hours * 3600
        return data

    @model_validator(mode="after")
    def valid(self) -> Self:
        if self.level == "L2" and self.end is None:
            raise ValueError("L2 requires a deadline")
        if self.end is not None and self.end <= self.start:
            raise ValueError("empty observation window")
        if (
            self.target.lower() in {"daytime", "bad wearther", "badweather", "bad weather"}
            or not self.target.isprintable()
        ):
            raise ValueError("reserved or invalid target name")
        if self.nframes * self.exptime > 86400:
            raise ValueError("sample exceeds one day")
        return self

    @property
    def deadline(self) -> datetime:
        return self.end or datetime.max.replace(tzinfo=UTC)


class QueueItem(Model):
    failures: int = 0
    bonus: int = 0
    first_start: Timestamp | None = None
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
    latest_start: Timestamp | None = None
    site: Site | None = None


class TaskResult(Model):
    event_id: Identifier
    dispatch_id: Identifier
    task_id: Identifier | None = None
    status: Literal["COMPLETE", "INCOMPLETE"]
    actual_nframes: int = Field(ge=0, strict=True)
    started_at: Timestamp | None = None
    ended_at: Timestamp
    released: StrictBool
    reason: str = Field(default="", max_length=200)
    result_ref: str | None = Field(default=None, max_length=240)
    phase: Identifier | None = None

    @model_validator(mode="after")
    def validate_task_id(self) -> Self:
        if self.started_at and self.started_at > self.ended_at:
            raise ValueError("start after end")
        if self.reason.upper() == "NOT_STARTED" and (
            self.actual_nframes or self.started_at or self.status != "INCOMPLETE"
        ):
            raise ValueError("inconsistent non-start")
        if self.task_id is None and not (
            self.status == "INCOMPLETE"
            and self.actual_nframes == 0
            and self.reason == "NOT_STARTED"
        ):
            raise ValueError("missing AAOS task id")
        return self
