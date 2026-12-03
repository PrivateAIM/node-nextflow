import os

from flame_nextflow.k8s.utils import find_service_names, get_current_namespace


def _require(name: str) -> str:
    value = os.getenv(name)
    if value is None:
        raise RuntimeError(f"Required environment variable '{name}' is not set")
    return value


def get_kong_base_url() -> str:
    # Public Kong proxy the launcher and the worker pods can both reach.
    return _require("KONG_BASE_URL").rstrip("/")


# ---- internal S3 object store (e.g. SeaweedFS) -----------------------------------------------------------

def get_internal_s3_endpoint() -> str:
    return _require("INTERNAL_S3_ENDPOINT")


def get_internal_s3_bucket() -> str:
    return os.getenv("NF_S3_BUCKET", "flame")


def get_internal_s3_prefix() -> str:
    return os.getenv("NF_S3_PREFIX", "Nextflow")


def get_internal_s3_access_key() -> str:
    return _require("AWS_ACCESS_KEY_ID")


def get_internal_s3_secret_key() -> str:
    return _require("AWS_SECRET_ACCESS_KEY")


def run_prefix(run_id: str) -> str:
    """Key prefix of everything a run stores (work/, inputs/, results/) inside the internal bucket."""
    return f"{get_internal_s3_prefix()}/{run_id}"


def run_location(run_id: str) -> str:
    return f"s3://{get_internal_s3_bucket()}/{run_prefix(run_id)}"


def get_storage_service_url() -> str:
    """In-cluster base URL of node-storage-service (paths /intermediate, /local, ...)."""
    url = os.getenv("NF_STORAGE_URL")
    if url:
        return url.rstrip("/")
    names = find_service_names("component=flame-storage-service", get_current_namespace())
    if len(names) != 1:
        raise RuntimeError("node-storage-service not found (label component=flame-storage-service); "
                           "set NF_STORAGE_URL")
    return f"http://{names[0]}:8080"
