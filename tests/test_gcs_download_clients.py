import os
import threading
from unittest.mock import MagicMock, patch

import pytest
from google.auth.exceptions import DefaultCredentialsError

os.environ["ENV"] = "test"

from gfw_pixetl.errors import MissingGCSKeyError  # noqa: E402
from gfw_pixetl.settings.globals import GLOBALS  # noqa: E402
from gfw_pixetl.utils import google, secrets  # noqa: E402


@pytest.fixture(autouse=True)
def fresh_thread_clients(monkeypatch):
    monkeypatch.setattr(google, "_THREAD_LOCAL", threading.local())


def _download(n: int) -> None:
    for i in range(n):
        # Call the undecorated function so a test failure is not retried.
        google.download_gcs.__wrapped__("bucket", f"key-{i}", f"/tmp/dst-{i}")


def test_download_gcs_reuses_one_client_per_thread():
    with patch.object(
        google.storage, "Client", side_effect=lambda: MagicMock()
    ) as ctor:
        _download(3)
        assert ctor.call_count == 1

        worker = threading.Thread(target=_download, args=(2,))
        worker.start()
        worker.join()
        # A new thread gets its own client, created once.
        assert ctor.call_count == 2


def test_download_gcs_does_not_cache_a_failed_client():
    clients = [DefaultCredentialsError("no key"), MagicMock()]

    def make_client():
        client = clients.pop(0)
        if isinstance(client, Exception):
            raise client
        return client

    with patch.object(google.storage, "Client", side_effect=make_client) as ctor:
        with pytest.raises(MissingGCSKeyError):
            _download(1)
        _download(2)
        assert ctor.call_count == 2


def test_concurrent_credential_setup_fetches_the_key_once(tmp_path, monkeypatch):
    key_file = str(tmp_path / "gcs" / "key.json")
    monkeypatch.setattr(GLOBALS, "aws_gcs_key_secret_arn", "arn:secret")
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)

    calls = 0
    calls_lock = threading.Lock()

    def get_secret_value(SecretId):
        nonlocal calls
        with calls_lock:
            calls += 1
        return {"SecretString": '{"type": "service_account"}'}

    client = MagicMock()
    client.get_secret_value.side_effect = get_secret_value
    start = threading.Barrier(16)

    def setup():
        start.wait()
        secrets.set_google_application_credentials(key_file)

    with patch.object(secrets, "get_secret_client", return_value=client):
        threads = [threading.Thread(target=setup) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    assert calls == 1
    with open(key_file) as f:
        assert f.read() == '{"type": "service_account"}'
    assert not [p for p in os.listdir(tmp_path / "gcs") if p.endswith(".tmp")]
    assert os.environ["GOOGLE_APPLICATION_CREDENTIALS"] == key_file
