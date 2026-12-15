import os
from typing import List, Optional

import pydantic
from pydantic import Field, PositiveInt

from gfw_pixetl import get_module_logger
from gfw_pixetl.models.enums import DstFormat
from gfw_pixetl.settings.models import EnvSettings

LOGGER = get_module_logger(__name__)


CPU_SYSFS_ROOT = "/sys/devices/system/cpu"


def _available_cpus() -> List[int]:
    """Return the logical CPU ids this process may run on.

    CPU affinity reflects container/cpuset restrictions when the
    platform exposes it; fall back to all host CPUs elsewhere.
    """
    get_affinity = getattr(os, "sched_getaffinity", None)
    if get_affinity is not None:
        try:
            cpus = sorted(get_affinity(0))
            if cpus:
                return cpus
        except OSError:
            pass
    return list(range(max(os.cpu_count() or 1, 1)))


def available_cpu_count() -> int:
    """Return the number of logical CPUs available to this process."""
    return len(_available_cpus())


def _read_text(path: str) -> Optional[str]:
    try:
        with open(path) as f:
            return f.read().strip() or None
    except OSError:
        return None


def available_physical_core_count(sysfs_root: str = CPU_SYSFS_ROOT) -> int:
    """Return the number of physical cores among the CPUs available to this
    process.

    Each logical CPU's ``topology/core_cpus_list`` (or the older
    ``thread_siblings_list``) names the logical CPUs that share its
    physical core; counting the distinct lists over the available CPUs
    counts cores. This gives the right answer without per-architecture
    rules: two SMT threads per core on most x86 EC2 instances, one on
    Graviton (no SMT), one on x86 instances launched with a single
    thread per core, and partial cores when a cpuset grants only one
    thread of a core.

    If the topology cannot be read (some sandboxes and hypervisors do not
    expose it), returns the logical CPU count instead.
    """
    cpus = _available_cpus()
    cores = set()
    for cpu in cpus:
        topology = os.path.join(sysfs_root, f"cpu{cpu}", "topology")
        siblings = _read_text(os.path.join(topology, "core_cpus_list")) or _read_text(
            os.path.join(topology, "thread_siblings_list")
        )
        if siblings is None:
            return len(cpus)
        cores.add(siblings)
    return max(len(cores), 1)


def default_process_worker_count(allocated_vcpus: Optional[int] = None) -> int:
    """Return the default worker count for CPU-heavy processing.

    One worker per physical core: pixETL processes are heavyweight
    (Python + GDAL) and gain little from running on both SMT threads of a
    core. PROCESS_WORKERS can still override it.

    When the job's vCPU allocation is known (*allocated_vcpus*), the
    count is capped at the physical cores that allocation amounts to on
    this host: half of it with two SMT threads per core, all of it
    without SMT (e.g. Graviton). On AWS Batch with EC2, a job's vCPUs are
    a CPU share, not a hard limit, so a small job packed onto a large
    instance still sees every core; without the cap it would start a
    worker per core of the whole instance.
    """
    cores = available_physical_core_count()
    if allocated_vcpus:
        threads_per_core = available_cpu_count() / cores
        cores = min(cores, max(1, round(allocated_vcpus / threads_per_core)))
    return cores


def default_gdal_threads_per_tile(
    workers: int,
    allocated_vcpus: Optional[int] = None,
    max_threads: int = 4,
) -> int:
    """Return how many GDAL threads each raster tile worker should use.

    Spreads the job's vCPUs over the tile workers that run at once:
    round(vCPUs / workers), between 1 and *max_threads*. With the default
    of one worker per physical core this gives one thread per vCPU
    overall: 2 per tile on x86 with two SMT threads per core (the second
    thread uses the core's otherwise idle sibling), 1 on Graviton, which
    has no SMT, so cores are not oversubscribed. When a job has fewer
    tiles than cores, the worker count drops to the tile count and each
    tile gets more threads (up to *max_threads*), using cores that would
    otherwise sit idle.

    The vCPUs are the CPUs available to this process, capped by
    *allocated_vcpus* when the job's allocation is known (see
    default_process_worker_count for why that matters on AWS Batch).
    """
    vcpus = available_cpu_count()
    if allocated_vcpus:
        vcpus = min(vcpus, allocated_vcpus)
    return max(1, min(max_threads, round(vcpus / max(workers, 1))))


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
    allocated_vcpus: Optional[PositiveInt] = Field(
        None,
        description="The job's vCPU allocation, when the scheduler knows it "
        "but cannot enforce it as a hard limit (AWS Batch on EC2 sets a CPU "
        "share). Caps the default process_workers at the physical cores "
        "this many vCPUs amount to on the host. Ignored when "
        "process_workers is set.",
    )
    process_workers: PositiveInt = Field(
        None,
        description="Maximum number of local CPU-heavy worker processes. "
        "Defaults to the number of physical cores available (one worker per "
        "core, not per SMT thread), read from the CPU topology and capped "
        "by allocated_vcpus when that is set.",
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
    raster_tile_gdal_threads: Optional[PositiveInt] = Field(
        None,
        description="GDAL threads each raster tile's window worker uses: "
        "the warp's NUM_THREADS option and GDAL_NUM_THREADS, which also "
        "covers GeoTIFF compression and decompression. Windows within a "
        "tile still run one after another; this parallelises the work inside "
        "each window. Threads share the window's buffers and the process's "
        "block cache (raster_gdal_cachemax_mb), so window reservations are "
        "unchanged; see MALLOC_ARENA_MAX in the Dockerfile for the "
        "allocator side. Unset (the default) spreads the job's vCPUs over "
        "the tile workers (see default_gdal_threads_per_tile): 2 on x86 "
        "with SMT at the default worker count, 1 on Graviton, more when "
        "there are fewer tiles than cores, up to "
        "raster_tile_gdal_threads_max. Set it to fix the count; 1 restores "
        "single-threaded GDAL.",
    )
    raster_tile_gdal_threads_max: PositiveInt = Field(
        4,
        description="Upper bound on the automatic raster_tile_gdal_threads. "
        "Warps and GeoTIFF compression gain less from each extra thread, "
        "and each adds a little memory for its own buffers.",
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
    download_workers: PositiveInt = Field(
        32,
        description=(
            "Maximum number of source files to download concurrently. "
            "Downloads wait on the network, not the CPU, and each file is a "
            "single stream (one connection per GCS file), so more streams in "
            "parallel use more of the instance's bandwidth. Raster source "
            "downloads only; vector database work uses DB_FETCH_WORKERS."
        ),
    )
    upload_workers: PositiveInt = Field(
        8,
        description="Maximum number of tiles to upload concurrently.",
    )
    cleanup_workers: PositiveInt = Field(
        4,
        description="Maximum number of tile work directories to clean up concurrently.",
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
        6.0,
        description="Memory reserved atomically for one concurrent GDAL "
        "stats/histogram scan (see MemoryAdmissionController.stats_slot()). "
        "Concurrency of stats scans is bounded by this reservation against "
        "real memory headroom, not by a fixed scan count. Derived from a "
        "run with up to 32 concurrent scans: cgroup memory climbed from "
        "~274GiB to ~546GiB as concurrently active scans rose from roughly "
        "1 to 32, a linear fit giving ~8-10GiB marginal memory per "
        "concurrently active scan (depending on which portion of the ramp "
        "is fit). The default of 6GiB is deliberately below that measured "
        "range, trading margin for scan concurrency; it was halved from an "
        "earlier 12GiB, which carried margin above the range. One "
        "dataset's data (RADD alerts, uint16, 10/100000 grid) blended with "
        "other concurrent transform activity in the same run, not an "
        "isolated measurement -- a reasonable starting point, not a "
        "validated number for every dataset/dtype.",
    )
    gdalinfo_cachemax_mb: PositiveInt = Field(
        256,
        description="GDAL_CACHEMAX, in MB, for the gdalinfo subprocess that "
        "reads tile metadata and computes statistics and histograms. A stats "
        "scan reads each block once, so a large block cache does not speed "
        "it up; without a bound GDAL caches up to 5% of the host's RAM per "
        "scan (about 9 GiB on a 192 GiB instance), all of which stays "
        "resident until the scan ends.",
    )
    memory_admission_poll_seconds: float = Field(
        1.0, description="Polling interval while memory admission is throttled."
    )
    vector_rasterize_reservation_gib: Optional[float] = Field(
        None,
        description="Manual override for the vector rasterize() memory "
        "reservation, in GiB. Leave unset (the default) to compute it "
        "automatically from the layer's actual grid resolution and output "
        "dtype/band count -- see vector_rasterize_reservation_base_gib, "
        "vector_rasterize_reservation_scale_factor, and "
        "VectorPipe._rasterize_reservation_bytes(). A fixed GiB value here "
        "was tried first and got this backwards: sized for a 10m-resolution "
        "WDPA run, it then over-throttled a 30m run by ~6x (30m tiles have "
        "roughly 1/6 the pixels), and would equally under-reserve for an "
        "even higher resolution or a wider layer (e.g. GADM boundaries with "
        "more bands or a larger dtype) than the run it was tuned from. Set "
        "this only to force a specific value regardless of grid/dtype, e.g. "
        "while diagnosing whether the formula itself is off for a layer.",
    )
    vector_rasterize_reservation_base_gib: float = Field(
        2.5,
        description="Fixed per-tile floor for the vector rasterize() memory "
        "reservation, in GiB, before adding the resolution-scaled term (see "
        "vector_rasterize_reservation_scale_factor). Real memory no longer "
        "scales anywhere close to proportionally with output pixel count "
        "now that GDAL_CACHEMAX is capped (see gdal.py) -- gdal_rasterize "
        "appears to stream output in bounded blocks rather than "
        "materializing the whole array, so real usage is dominated by a "
        "roughly fixed cost (GDAL's small cache, the in-memory vector "
        "GeoDataFrame, process overhead) with only a modest "
        "resolution-dependent term on top. Fit from two WDPA data points "
        "(30m grid: ~1.92GiB real; 10m grid: ~3.0GiB real, despite a "
        "6.25x larger raw output array) as reservation ~= 1.7GiB + 0.14 x "
        "raw_array_bytes, then both terms scaled up ~1.5x for margin, "
        "since two points is thin evidence for a fitted model. Revisit if "
        "a layer with meaningfully different dtype/band-count/feature "
        "density shows this doesn't hold.",
    )
    vector_rasterize_reservation_scale_factor: float = Field(
        0.2,
        description="Coefficient applied to a vector tile's raw, "
        "uncompressed output array size (cols * rows * band_count * dtype "
        "itemsize) and added to vector_rasterize_reservation_base_gib to "
        "estimate gdal_rasterize's real per-tile memory footprint, when "
        "vector_rasterize_reservation_gib is not set to a manual override. "
        "This replaced a flat multiplier applied to the whole raw array "
        "(vector_rasterize_reservation_overhead) that could not "
        "simultaneously be safe at low resolution (where real usage tracks "
        "close to the raw array, ~1.3x) and non-wasteful at high resolution "
        "(where real usage was only ~0.3x the raw array) -- see "
        "vector_rasterize_reservation_base_gib for the fit this and that "
        "constant come from together.",
    )
    vector_rasterize_reservation_floor_gib: float = Field(
        0.5,
        description="Minimum vector rasterize() memory reservation "
        "regardless of the computed formula result, so a very coarse grid "
        "or a small dtype can't compute a near-zero reservation that would "
        "effectively disable admission throttling for that layer.",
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

    @pydantic.validator("process_workers", pre=True, always=True)
    def set_process_workers(cls, v, *, values, **kwargs):
        if v is None:
            return default_process_worker_count(values.get("allocated_vcpus"))
        return v

    @pydantic.validator("db_password", pre=True, always=True)
    def hide_password(cls, v):
        return Secret(v) or None


GLOBALS = Globals()
