import threading
from typing import List, Sequence

from google.auth.exceptions import DefaultCredentialsError
from google.cloud import storage
from retrying import retry

from gfw_pixetl.errors import MissingGCSKeyError, retry_if_missing_gcs_key_error

_THREAD_LOCAL = threading.local()


def _thread_storage_client() -> storage.Client:
    """Return this thread's GCS client, creating it on first use.

    Source downloads run on a thread pool, one file per call. Creating a
    client per file means loading credentials and opening a new HTTP
    session every time; reusing one per thread keeps its connection pool.
    Clients are not shared between threads, since their HTTP sessions
    are not guaranteed to be thread-safe.
    """
    client = getattr(_THREAD_LOCAL, "storage_client", None)
    if client is None:
        try:
            client = storage.Client()
        except DefaultCredentialsError:
            raise MissingGCSKeyError()
        _THREAD_LOCAL.storage_client = client
    return client


@retry(
    retry_on_exception=retry_if_missing_gcs_key_error,
    stop_max_attempt_number=2,
)
def download_gcs(bucket: str, key: str, dst: str) -> None:
    storage_client = _thread_storage_client()
    gs_bucket = storage_client.bucket(bucket)
    blob = gs_bucket.blob(key)
    blob.download_to_filename(dst)


@retry(
    retry_on_exception=retry_if_missing_gcs_key_error,
    stop_max_attempt_number=2,
)
def get_gs_files(
    bucket: str, prefix: str, extensions: Sequence[str] = (".tif",)
) -> List[str]:
    """Get all matching files in GCS."""

    try:
        storage_client = storage.Client()
    except DefaultCredentialsError:
        raise MissingGCSKeyError()

    blobs = storage_client.list_blobs(bucket, prefix=prefix)
    files = [
        f"/vsigs/{bucket}/{blob.name}"
        for blob in blobs
        if any(blob.name.endswith(ext) for ext in extensions)
    ]
    return files
