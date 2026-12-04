import shlex

from kubernetes import client

from flame_nextflow import config
from flame_nextflow.k8s.constants import NFConfig


def _secret_env(name: str, key: str) -> client.V1EnvVar:
    return client.V1EnvVar(name=name, value_from=client.V1EnvVarSource(
        secret_key_ref=client.V1SecretKeySelector(name=NFConfig.S3_SECRET_NAME.value, key=key)))


def create_nextflow_run(run_id: str, pipeline_name: str, run_args: list[str], namespace: str) -> None:
    """Submit a Job that runs the pipeline; raises kubernetes.client.ApiException if the API refuses it."""
    config_file = f"{NFConfig.CONF_MOUNT.value}/{NFConfig.CONFIGMAP_KEY.value}"
    # With a shared work volume, Nextflow works on the mount; the files are the same objects as in S3
    work_dir = (f"{NFConfig.WORK_MOUNT.value}/{run_id}/work" if NFConfig.WORK_PVC.value
                else f"{config.run_location(run_id)}/work")
    command = shlex.join(["nextflow", "run", pipeline_name, "-c", config_file, "-work-dir", work_dir, *run_args])

    env = [
        client.V1EnvVar(name="NXF_JVM_ARGS", value="-Xms1g -Xmx7g"),  # cap JVM heap
        client.V1EnvVar(name="NXF_HOME", value="/tmp/.nextflow"),  # ephemeral local dir
        client.V1EnvVar(name="NXF_WORK", value=work_dir),
        client.V1EnvVar(name="RUN_ID", value=run_id),
        client.V1EnvVar(name="WEBHOOK_URL", value=NFConfig.WEBHOOK_URL.value),
        client.V1EnvVar(name="STORAGE_LOCATION", value=config.run_location(run_id)),
        _secret_env("AWS_ACCESS_KEY_ID", "admin_access_key_id"),
        _secret_env("AWS_SECRET_ACCESS_KEY", "admin_secret_access_key"),
    ]
    volume_mounts = [client.V1VolumeMount(name="config", mount_path=NFConfig.CONF_MOUNT.value)]
    configmap_key = NFConfig.CONFIGMAP_KEY.value
    volumes = [client.V1Volume(name="config", config_map=client.V1ConfigMapVolumeSource(
        name=NFConfig.CONFIGMAP_NAME.value, items=[client.V1KeyToPath(key=configmap_key, path=configmap_key)]))]

    if NFConfig.WORK_PVC.value:
        # tasks symlink pipeline assets (e.g. multiqc_config.yml); keep the checkout on the shared volume
        env.append(client.V1EnvVar(name="NXF_ASSETS", value=f"{NFConfig.WORK_MOUNT.value}/{run_id}/assets"))
        volume_mounts.append(client.V1VolumeMount(name="work", mount_path=NFConfig.WORK_MOUNT.value))
        volumes.append(
            client.V1Volume(
                name="work",
                persistent_volume_claim=client.V1PersistentVolumeClaimVolumeSource(claim_name=NFConfig.WORK_PVC.value)
            )
        )

    container = client.V1Container(
        name="nf",
        image=NFConfig.NF_IMAGE.value,
        image_pull_policy="IfNotPresent",
        command=["/bin/bash", "-lc"],
        args=[NFConfig.JOB_SCRIPT.value.format(config_file=config_file, command=command)],
        env=env,
        volume_mounts=volume_mounts,
        resources=client.V1ResourceRequirements(requests=NFConfig.REQUEST_SPECS.value,
                                                limits=NFConfig.LIMIT_SPECS.value),
    )
    job = client.V1Job(
        api_version="batch/v1",
        kind="Job",
        metadata=client.V1ObjectMeta(name=run_id, namespace=namespace,
                                     labels={"app": run_id, "component": "flame-analysis-nf"}),
        spec=client.V1JobSpec(
            backoff_limit=NFConfig.BACKOFF_LIMIT.value,
            template=client.V1PodTemplateSpec(spec=client.V1PodSpec(
                service_account_name=NFConfig.SERVICE_ACCOUNT.value,
                restart_policy="Never",
                containers=[container],
                volumes=volumes,
            )),
        ),
    )
    client.BatchV1Api().create_namespaced_job(namespace=namespace, body=job)
