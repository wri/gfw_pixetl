import importlib.util
import json
import sys
from pathlib import Path

_SCRIPT = Path(__file__).parents[1] / "scripts" / "plot_telemetry.py"
_spec = importlib.util.spec_from_file_location("plot_telemetry", _SCRIPT)
plot_telemetry = importlib.util.module_from_spec(_spec)
# dataclasses look the module up in sys.modules while it executes.
sys.modules["plot_telemetry"] = plot_telemetry
_spec.loader.exec_module(plot_telemetry)  # type: ignore[union-attr]


def _sample(ts_ms, **values):
    return json.dumps(
        {
            "event": "pixetl.telemetry",
            "schema_version": 1,
            "_aws": {"Timestamp": ts_ms},
            **values,
        }
    )


METADATA = json.dumps(
    {
        "event": "pixetl.telemetry.metadata",
        "schema_version": 1,
        "timestamp": 1.0,
        "JobId": "job-1",
        "Attempt": "1",
        "PixETLVersion": "1.9.0",
        "Dataset": "umd_tree_cover_loss",
        "DatasetVersion": "v1.12",
    }
)


def test_metadata_record_reaches_run_summary():
    lines = [
        "2026-01-01T00:00:00Z " + METADATA,
        _sample(2000, CgroupMemUsed=10),
        "some unrelated log line",
        _sample(1000, CgroupMemUsed=5),
    ]

    samples, unsupported = plot_telemetry.parse_telemetry_lines(lines)

    assert unsupported == 0
    assert [s.timestamp_ms for s in samples] == [1000, 2000]
    assert plot_telemetry._run_metadata(samples) == {
        "pixetl_version": "1.9.0",
        "dataset": "umd_tree_cover_loss",
        "dataset_version": "v1.12",
    }


def test_metadata_is_not_counted_as_a_sample_and_does_not_override_samples():
    samples, _ = plot_telemetry.parse_telemetry_lines(
        [_sample(1000, JobId="from-sample"), METADATA]
    )

    assert len(samples) == 1
    assert samples[0].values["JobId"] == "from-sample"
    assert samples[0].values["Dataset"] == "umd_tree_cover_loss"


def test_unsupported_schema_versions_are_counted():
    record = json.loads(_sample(1000))
    record["schema_version"] = 99

    samples, unsupported = plot_telemetry.parse_telemetry_lines([json.dumps(record)])

    assert samples == []
    assert unsupported == 1
