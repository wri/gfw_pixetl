from psycopg2 import OperationalError as PsycoOperationalError
from psycopg2.errors import QueryCanceled
from rasterio import RasterioIOError
from sqlalchemy.exc import OperationalError as SQLAOperationalError

from gfw_pixetl import get_module_logger
from gfw_pixetl.settings.gdal import GDAL_ENV
from gfw_pixetl.settings.globals import GLOBALS
from gfw_pixetl.utils.secrets import set_google_application_credentials

LOGGER = get_module_logger(__name__)


class GDALError(Exception):
    pass


class GDALNoneTypeError(GDALError):
    pass


class GDALAccessDeniedError(GDALError):
    pass


class GDALAWSConfigError(GDALError):
    pass


class VolumeNotReadyError(Exception):
    pass


class MissingGCSKeyError(Exception):
    pass


class PGConnectionInterruptedError(Exception):
    pass


def retry_on_gdal_errors(exception) -> bool:
    """Return True if we should retry (in this case when it's an IOError or
    connection error), False otherwise."""
    is_none_type_error: bool = isinstance(exception, GDALNoneTypeError)
    is_connection_error: bool = isinstance(exception, PGConnectionInterruptedError)

    if is_none_type_error:
        LOGGER.warning("GDALNoneType exception - RETRY")
    elif is_connection_error:
        LOGGER.warning("PGConnectionInterruptedError exception - RETRY")

    return is_none_type_error or is_connection_error


def retry_if_volume_not_ready(exception) -> bool:
    """Return True if we should retry (in this case when Volume not yet ready),
    False otherwise."""
    is_not_ready: bool = isinstance(exception, VolumeNotReadyError)
    if is_not_ready:
        LOGGER.warning("Volume not ready - RETRY")
    return is_not_ready


def retry_if_rasterio_error(exception) -> bool:
    is_rasterio_error: bool = isinstance(exception, RasterioIOError)
    if is_rasterio_error:
        LOGGER.warning("RasterioIO Error - RETRY")
    return is_rasterio_error


def retry_if_rasterio_io_error(exception) -> bool:
    is_rasterio_io_error: bool = isinstance(
        exception, RasterioIOError
    ) and "IReadBlock failed" in str(exception)
    if is_rasterio_io_error:
        LOGGER.warning("RasterioIO Error - RETRY")
    return is_rasterio_io_error


def is_statement_timeout(exception) -> bool:
    """True if a DB query was cancelled, e.g. by statement_timeout.

    Not retried: the same query against the same data would time out
    again.
    """
    return isinstance(exception, QueryCanceled) or isinstance(
        getattr(exception, "orig", None), QueryCanceled
    )


def retry_if_db_fell_over(exception) -> bool:
    if isinstance(exception, (PsycoOperationalError, SQLAOperationalError)) and (
        "SSL SYSCALL error: EOF detected" in str(exception)
        or "Connection refused" in str(exception)
        or "out of memory" in str(exception)
    ):
        LOGGER.warning("SQLA error (suspect the DB fell over) - RETRY")
        return True  # i.e. retry
    return False  # i.e. don't retry


def retry_if_missing_gcs_key_error(exception) -> bool:
    is_missing_gcs_key_error: bool = isinstance(exception, MissingGCSKeyError)
    if (
        is_missing_gcs_key_error
        and GDAL_ENV.get("GOOGLE_APPLICATION_CREDENTIALS")
        and GLOBALS.aws_gcs_key_secret_arn
    ):
        set_google_application_credentials(GDAL_ENV["GOOGLE_APPLICATION_CREDENTIALS"])

    elif is_missing_gcs_key_error and (
        not GDAL_ENV["GOOGLE_APPLICATION_CREDENTIALS"]
        or not GLOBALS.aws_gcs_key_secret_arn
    ):
        raise RuntimeError(
            "Both GOOGLE_APPLICATION_CREDENTIALS and GCS_KEY_SECRET_ARN variables must be set"
        )

    return is_missing_gcs_key_error


def _file_does_not_exist(e: Exception) -> bool:
    """Check if RasterIO can access file.

    If file is inaccessible or does not exist, rasterio will always
    raise RasterioIOError. Error messages will differ, depending on the
    access method, if file exists or is inaccessible. However, end
    result should always be the same.
    """

    errors = [
        "does not exist in the file system, and is not recognized as a supported dataset name",
        "The specified key does not exist",
        "No such file or directory",
        "not recognized as a supported file format",
        "Access Denied",
        # Some access paths raise a generic HTTP error rather than an
        # S3-SDK-style or local-filesystem-style message for the exact
        # same "file genuinely doesn't exist yet" condition -- the normal,
        # expected case on the first-ever run of a new dataset version.
        # HTTP 404 unambiguously means Not Found per the HTTP spec, so
        # this is safe to treat the same as the messages above rather
        # than letting it propagate as a fatal, job-ending exception.
        "HTTP response code: 404",
    ]

    return isinstance(e, RasterioIOError) and any(error in str(e) for error in errors)
