import os
from enum import Enum


class NFConfig(Enum):
    # Optional env values
    SERVICE_ACCOUNT = os.getenv("NF_SERVICE_ACCOUNT", "nextflow-sa")
    NF_IMAGE = os.getenv("NF_IMAGE", "nextflow/nextflow:25.10.8")  # 25.04's S3 plugin misreads SeaweedFS listings
    CONFIGMAP_NAME = os.getenv("NF_CONFIGMAP", "nextflow-config")
    CONFIGMAP_KEY = os.getenv("NF_CONFIGMAP_KEY", "nextflow.config")
    BACKOFF_LIMIT = int(os.getenv("NF_BACKOFF_LIMIT", "0"))
    S3_SECRET_NAME = os.getenv("NF_S3_SECRET", "seaweedfs-s3-secret")

    # Optional shared work volume instead of Fusion: an RWX PVC (e.g. SeaweedFS CSI) whose root is the filer
    # directory behind s3://{bucket}/{prefix}, so the same files stay reachable through S3.
    # The Nextflow config must set k8s.storageClaimName / k8s.storageMountPath to the same values.
    WORK_PVC = os.getenv("NF_WORK_PVC")
    WORK_MOUNT = os.getenv("NF_WORK_MOUNT", "/workspace")

    WEBHOOK_URL = os.getenv("WEBHOOK_URL", "http://nextflow-launcher:8000") + "/nextflow/conclude"
    CONF_MOUNT = "/conf"

    # Runs Nextflow, then reports the outcome to the launcher's /conclude webhook (body = ConcludeNextflowRun).
    JOB_SCRIPT = """
    set -Eeuo pipefail

    notify() {{
      body=$(printf '{{"run_id":"%s","run_status":"%s"}}' "$RUN_ID" "$1")
      for delay in 1 2 4 8 16; do
        if curl -fsS -X POST "$WEBHOOK_URL" -H "Content-Type: application/json" --data "$body"; then
          echo "Conclude webhook delivered: $1"
          return 0
        fi
        echo "Webhook attempt failed; retrying in $delay s..." >&2
        sleep "$delay"
      done
      echo "Webhook failed after retries; continuing." >&2  # don't block Job termination on notify issues
    }}
    
    echo 'Nextflow:' && nextflow -version
    echo 'Using config:' && cat {config_file}
    
    if {command}; then
      notify "succeeded"
    else
      # stdout only has the summary; the exception details are in Nextflow's own log
      echo '--- exceptions from .nextflow.log ---'
      grep -E -B1 -A25 'Exception' .nextflow.log 2>/dev/null | head -150 || true
      notify "failed"
      exit 1
    fi
    """

    # Hardware specs
    REQUEST_SPECS = {"cpu": os.getenv("NF_CPU_REQUEST", "500m"), "memory": os.getenv("NF_MEMORY_REQUEST", "4Gi")}
    LIMIT_SPECS = {"cpu": os.getenv("NF_CPU_LIMIT", "1"), "memory": os.getenv("NF_MEMORY_LIMIT", "8Gi")}
