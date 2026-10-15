import os
from typing import Optional

import psutil
import pydantic
from pydantic import Field, PositiveInt

from gfw_pixetl import get_module_logger
from gfw_pixetl.models.enums import DstFormat
from gfw_pixetl.settings.models import EnvSettings

LOGGER = get_module_logger(__name__)


def available_cpu_count() -> int:
    """Return the number of logical CPUs available to this process.

    CPU affinity reflects container/cpuset restrictions when the
    platform exposes it; fall back to the host-reported CPU count
    elsewhere.
    """
    get_affinity = getattr(os, "sched_getaffinity", None)
    if get_affinity is not None:
        try:
            return max(len(get_affinity(0)), 1)
        except OSError:
            pass
    return max(os.cpu_count() or 1, 1)


class Secret:
    """Holds a string value that should not be revealed in tracebacks etc.

    You should cast the value to `str` at the point it is required.
    """

    def __init__(self, value: str):
        self._value = value

    def __repr__(self) -> str:
        class_name = self.__class__.__name__
        return f"{class_name}('**********')"

    def __str__(self) -> str:
        return self._value


class Globals(EnvSettings):

    #####################
    # General
    #####################

    default_dst_format = DstFormat.geotiff

    #####################
    # Resource management
    ######################
    process_workers: PositiveInt = Field(
        available_cpu_count(),
        description="Maximum number of local CPU worker processes.",
    )
    max_mem: PositiveInt = Field(
        psutil.virtual_memory()[1] / 1000000,
        description="Max memory available to pixETL",
    )
    raster_window_target_mb: PositiveInt = Field(
        1024,
        description="Target memory footprint for one raster transform "
        "window, in MB, before the working-copies multiplier (see "
        "raster_window_working_copies/raster_window_calc_working_copies). "
        "Deliberately independent of worker count or total instance "
        "memory: the goal is that every window, on any instance or "
        "worker-count configuration, aims for roughly the same footprint, "
        "so MEMORY_ADMISSION's live cgroup-pressure gate -- not a static "
        "a-priori division of total memory by an assumed worker count -- "
        "is what decides how many can run concurrently. Replaces the old "
        "divisor setting, which conflated worker-count fair-share with "
        "dtype/band adjustments _block_byte_size() already accounts for. "
        "Starting guess (roughly matching vector rasterize's proven-safe "
        "512MB, scaled up modestly since raster windows are read, not "
        "burned-and-copied), not yet validated against a live run.",
    )
    raster_tile_kill_retries: int = Field(
        2,
        ge=0,
        description="How many times to rerun a raster tile whose window "
        "worker was killed by a signal (in practice the OOM killer). Memory "
        "admission reserves an estimate per window, but the window worker's "
        "GDAL block cache (up to raster_gdal_cachemax_mb) grows after the "
        "tile's startup reservation is released, so admission can "
        "over-commit. With the pipeline-wide OOM retry removed, this is the "
        "safety net: the rerun starts from scratch and waits for admission "
        "like any other window. 0 disables it.",
    )
    raster_gdal_cachemax_mb: PositiveInt = Field(
        4096,
        description="Per-process bound for GDAL_CACHEMAX (the general GDAL "
        "block cache), for raster transform's window read/warp step and "
        "the shared geotiff-copy step -- deliberately a separate setting "
        "from raster_window_target_mb, not reusing it, so this can be "
        "tuned without disturbing window/warp sizing. A first attempt at "
        "1024MB (matching raster_window_target_mb) coincided with "
        "~unchanged peak memory (72.2% vs. 72.4% on the same 164-tile, "
        "~96-worker run) but a ~26% longer run -- suggesting GDAL's own "
        "default (5% of host RAM per process, uncoordinated across "
        "processes) was not actually the driver of that peak, and that "
        "window/warp reads were losing real repeat-read caching benefit "
        "without a corresponding safety gain. 4096MB is a middle ground: "
        "at ~96 concurrent workers, the theoretical aggregate ceiling "
        "(96 x 4GiB =~ 384GiB) stays well under a ~797GiB instance, "
        "unlike GDAL's raw default's multi-terabyte theoretical ceiling, "
        "while giving GDAL noticeably more room than 1024MB to retain "
        "cached blocks across a warp's overlapping reads. Still a "
        "starting guess for this specific experiment, not a validated "
        "value -- the next run is what actually tests whether raising it "
        "recovers throughput without meaningfully raising peak memory.",
    )
    raster_window_working_copies: PositiveInt = Field(
        2,
        description="How many simultaneous copies of one window's data a "
        "transform needs in memory at once -- e.g. a resampling "
        "algorithm's input block plus its output/accumulation buffer. "
        "Applied by dividing how many blocks fit in "
        "raster_window_target_mb (fewer, smaller blocks per window when "
        "more copies are needed), so the reservation MEMORY_ADMISSION "
        "receives still matches the target footprint rather than growing "
        "past it. A starting guess carried over in spirit from the old "
        "divisor heuristic's float/float64 adjustments, but as an "
        "explicit, named multiplier instead of folded into worker-count "
        "math -- not yet validated against a live run.",
    )
    raster_window_calc_working_copies: PositiveInt = Field(
        3,
        description="Like raster_window_working_copies, but used instead "
        "of it (not on top of it) when the layer has a calc expression "
        "(self.layer.calc is not None): evaluating an expression against "
        "the source plausibly needs more simultaneous working memory "
        "(input array(s), intermediate expression evaluation, output "
        "array) than a plain resampling copy does. Carried over in spirit "
        "from the old divisor heuristic's 'squared for calc operations' "
        "adjustment -- not yet validated against a live run.",
    )
    memory_admission_enabled: bool = Field(
        True, description="Throttle new raster transforms under cgroup memory pressure."
    )
    memory_admission_high_watermark: float = Field(
        0.80,
        description="Stop admitting new transforms/windows at this memory fraction.",
    )
    memory_admission_resume_watermark: float = Field(
        0.75, description="Resume transform admission below this memory fraction."
    )
    memory_admission_reservation_gib: float = Field(
        4.0,
        description="Temporary memory reservation for each newly admitted transform.",
    )
    memory_admission_window_reservation_gib: float = Field(
        4.0,
        description="Memory reserved atomically before dispatching each raster window.",
    )
    raster_stats_reservation_gib: float = Field(
        12.0,
        description="Memory reserved atomically for one concurrent GDAL "
        "stats/histogram scan (see MemoryAdmissionController.stats_slot()). "
        "Concurrency of stats scans is bounded by this reservation against "
        "real memory headroom, not by a fixed scan count. Derived from a "
        "run with up to 32 concurrent scans: cgroup memory climbed from "
        "~274GiB to ~546GiB as concurrently active scans rose from roughly "
        "1 to 32, a linear fit giving ~8-10GiB marginal memory per "
        "concurrently active scan (depending on which portion of the ramp "
        "is fit); 12GiB carries some margin above that range. One "
        "dataset's data (RADD alerts, uint16, 10/100000 grid) blended with "
        "other concurrent transform activity in the same run, not an "
        "isolated measurement -- a reasonable starting point, not a "
        "validated number for every dataset/dtype.",
    )
    memory_admission_poll_seconds: float = Field(
        1.0, description="Polling interval while memory admission is throttled."
    )
    db_fetch_workers: PositiveInt = Field(
        8,
        description="Maximum number of concurrent worker processes allowed to "
        "query the source database at once (vector pipe's filter_src_tiles "
        "and fetch_tile_data stages). This is a budget for the *source* "
        "database's capacity, not the pixETL host's CPU, so it is "
        "intentionally decoupled from process_workers and should be "
        "tuned to what the database can sustain.",
    )
    db_pool_size: PositiveInt = Field(
        2,
        description="Number of pooled connections each DB worker *process* "
        "keeps open and reuses across tiles, instead of opening a brand new "
        "connection for every tile.",
    )
    db_pool_max_overflow: int = Field(
        1,
        description="Extra connections a DB worker process may open above "
        "db_pool_size before it waits for one to free up.",
    )
    db_pool_recycle_seconds: PositiveInt = Field(
        300,
        description="Recycle pooled DB connections older than this many "
        "seconds, so long-lived worker processes don't hold onto "
        "connections the DB (or an intermediate proxy/load balancer) has "
        "silently dropped.",
    )
    db_connect_timeout_seconds: PositiveInt = Field(
        10,
        description="TCP connect timeout, in seconds, for new connections to "
        "the source database.",
    )
    db_statement_timeout_ms: PositiveInt = Field(
        120000,
        description="Postgres statement_timeout, in milliseconds, applied to "
        "every vector source DB query. Caps how long a single slow/expensive "
        "intersection query can hold a connection (and DB-side memory/CPU) "
        "instead of running indefinitely.",
    )

    ########################
    # PostgreSQL authentication
    ########################
    db_username: Optional[str] = Field(
        None, env="PGUSER", description="PostgreSQL user name"
    )
    db_password: Optional[Secret] = Field(
        None, env="PGPASSWORD", description="PostgreSQL password"
    )
    db_host: Optional[str] = Field(None, env="PGHOST", description="PostgreSQL host")
    db_port: Optional[int] = Field(None, env="PGPORT", description="PostgreSQL port")
    db_name: Optional[str] = Field(
        None, env="PGDATABASE", description="PostgreSQL database name"
    )

    ######################
    # AWS configuration
    ######################
    aws_region: str = Field("us-east-1", description="AWS region")
    aws_batch_job_id: Optional[str] = Field(None, description="AWS Batch job ID")
    aws_job_role_arn: Optional[str] = Field(
        None,
        description="ARN of the AWS IAM role which runs the batch job on docker host",
    )
    aws_gcs_key_secret_arn: Optional[str] = Field(
        None, description="ARN of AWS Secret which holds GCS key"
    )

    aws_endpoint_url: Optional[str] = Field(
        None, description="Endpoint URL for AWS S3 Server (required for Moto)"
    )

    aws_secretsmanager_url: Optional[str] = Field(
        None,
        description="Endpoint URL for AWS Secretsmanager Server (required for Moto)",
    )

    @pydantic.validator("db_password", pre=True, always=True)
    def hide_password(cls, v):
        return Secret(v) or None

    @pydantic.validator("max_mem", pre=True, always=True)
    def set_max_mem(cls, v, *, values, **kwargs):
        max_mem = max(min(psutil.virtual_memory()[1] / 1000000, float(v)), 1)
        LOGGER.info(f"Set maximum memory to {max_mem} MB")
        return max_mem


GLOBALS = Globals()
