import os
from copy import deepcopy

from gfw_pixetl.settings.globals import Globals


def test_global_workers():
    config = Globals()
    assert config.num_processes == os.cpu_count()
    assert config.workers == os.cpu_count()

    config.workers = os.cpu_count() + 1
    assert config.num_processes == os.cpu_count()
    assert config.workers == os.cpu_count()

    config.num_processes = 1
    assert config.num_processes == 1
    assert config.workers == 1

    config = Globals(num_processes=2, workers=3)
    assert config.num_processes == 2
    assert config.workers == 2

    config = Globals(cores=4, num_processes=3, workers=2)
    assert config.num_processes == 3
    assert config.workers == 2

    vars = deepcopy(os.environ)

    os.environ["NUM_PROCESSES"] = "2"
    config = Globals(workers=3)
    if os.cpu_count() >= 2:
        assert config.num_processes == 2
        assert config.workers == 2
    else:
        assert config.num_processes == 1
        assert config.workers == 1

    os.environ = vars


def test_memory_admission_defaults():
    config = Globals()
    assert config.memory_admission_enabled is True
    assert config.memory_admission_high_watermark == 0.80
    assert config.memory_admission_resume_watermark == 0.75
    assert config.memory_admission_reservation_gib == 4.0
    assert config.memory_admission_window_reservation_gib == 4.0
    assert config.raster_stats_reservation_gib == 12.0
    assert config.memory_admission_poll_seconds == 1.0
