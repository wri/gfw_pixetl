import os
import threading

from gfw_pixetl import get_module_logger
from gfw_pixetl.settings.globals import GLOBALS
from gfw_pixetl.utils.aws import get_secret_client

LOGGER = get_module_logger(__name__)

# Source files download on many threads at once. If the key file is
# missing, each thread that fails to find credentials lands here; the lock
# makes one of them fetch and write the key while the others wait and then
# find it in place.
_CREDENTIALS_LOCK = threading.Lock()


def set_google_application_credentials(credential_file):
    with _CREDENTIALS_LOCK:
        _set_google_application_credentials(credential_file)


def _set_google_application_credentials(credential_file):

    # We will not reach out to AWS Secret Manager if no secret is set.
    if not GLOBALS.aws_gcs_key_secret_arn:
        LOGGER.warning(
            "No GCS secret set. Will not update Google Application Credential file."
        )

    elif not os.path.isfile(credential_file):
        LOGGER.info("GCS key is missing. Try to fetch key from secret manager")

        client = get_secret_client()
        response = client.get_secret_value(SecretId=GLOBALS.aws_gcs_key_secret_arn)

        os.makedirs(
            os.path.dirname(credential_file),
            exist_ok=True,
        )

        LOGGER.info("Write GCS key to file")
        # Write then rename, so no reader ever sees a partly written key.
        tmp_file = f"{credential_file}.{os.getpid()}.{threading.get_ident()}.tmp"
        with open(tmp_file, "w") as f:
            f.write(response["SecretString"])
        os.replace(tmp_file, credential_file)

    # make sure that global ENV VAR is set
    if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") != credential_file:
        LOGGER.info("Update ENV GOOGLE_APPLICATION_CREDENTIALS")
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = credential_file
