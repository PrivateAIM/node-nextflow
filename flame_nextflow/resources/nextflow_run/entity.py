import threading
import time
from typing import Optional

from fastapi import HTTPException
from kubernetes.client import ApiException
from pydantic import BaseModel

from flame_nextflow import config
from flame_nextflow.k8s.kubernetes import create_nextflow_run
from flame_nextflow.k8s.utils import delete_job, get_current_namespace
from flame_nextflow.resources.clients.analysis_client import AnalysisClient
from flame_nextflow.resources.database.entity import Database
from flame_nextflow.storage.internal_s3 import InternalS3Client
from flame_nextflow.storage.kong_utils import KongUtils


RESULTS_DIR = "results/"  # below the run's prefix; manifest keys are relative to it


class InputRef(BaseModel):
    key: str
    param_name: str
    samplesheet: bool = False


class CreateNextflowRun(BaseModel):
    analysis_id: str = 'analysis_id'
    project_id: str = 'project_id'
    pipeline_name: str = 'pipeline_name'
    run_args: list[str] = []
    inputs: list[InputRef] = []
    kong_apikey: Optional[str] = None
    kong_datastore: Optional[str] = None


class ConcludeNextflowRun(BaseModel):
    run_id: str = 'run_id'
    run_status: str = 'run_status'


class DeleteNextflowRun(BaseModel):
    analysis_id: str = 'analysis_id'
    salvaged_paths: list[str] = []


class NextflowRunEntity:
    def __init__(self,
                 analysis_id: str,
                 project_id: str,
                 pipeline_name: Optional[str] = None,
                 run_args: Optional[list[str]] = None,
                 time_created: Optional[float] = None) -> None:
        self.analysis_id = analysis_id
        self.project_id = project_id
        self.pipeline_name = pipeline_name
        self.run_args = run_args
        self.run_id = f"nf-run-{self.analysis_id}"
        self.time_created = time_created or time.time()

    @classmethod
    def from_database_with_run_id(cls, run_id: str, database: Database) -> 'NextflowRunEntity':
        nf_run = database.get_nf_run_by_run_id(run_id)
        return cls(analysis_id=nf_run.analysis_id,
                   project_id=nf_run.project_id,
                   time_created=nf_run.time_created)

    @classmethod
    def from_database_with_analysis_id(cls, analysis_id: str, database: Database) -> 'NextflowRunEntity':
        nf_run = database.get_nf_run_by_analysis_id(analysis_id)
        return cls(analysis_id=nf_run.analysis_id,
                   project_id=nf_run.project_id,
                   time_created=nf_run.time_created)

    def __str__(self) -> str:
        return (f"NextflowRunEntity(analysis_id={self.analysis_id}, pipeline_name={self.pipeline_name}, "
                f"run_args={self.run_args}, run_id={self.run_id})")

    @property
    def results_prefix(self) -> str:
        return f"{config.run_prefix(self.run_id)}/{RESULTS_DIR}"

    # ---- start / stop ------------------------------------------------------------------------------

    def start(self,
              database: Database,
              inputs: list[InputRef],
              kong_apikey: str,
              kong_datastore: str) -> dict[str, str]:
        if self.pipeline_name is None or self.run_args is None:
            raise HTTPException(status_code=500,
                                detail=f"Missing value for pipeline_name and/or run_args in {self}")

        # "{run_id}" lets callers point outputs at a per-run location they cannot know beforehand,
        # e.g. --outdir s3://flame/Nextflow/{run_id}/results
        run_args = [arg.replace("{run_id}", self.run_id) for arg in self.run_args]
        if inputs:
            run_args += self._input_args(inputs, kong_apikey, kong_datastore)

        database.create_nf_run(self.run_id, self.analysis_id, self.time_created)
        try:
            create_nextflow_run(run_id=self.run_id, pipeline_name=self.pipeline_name, run_args=run_args,
                                namespace=get_current_namespace())
        except ApiException as e:
            error_message = f"Exception during nextflow run creation with {self}: {e}"
            print(error_message)
            raise HTTPException(status_code=500, detail=error_message)
        return {"status": "job submitted", "run_id": self.run_id}

    def delete(self, database: Database) -> None:
        delete_job(self.run_id, get_current_namespace())
        database.delete_nf_run(self.run_id)

    # ---- conclude: results, callback ---------------------------------------------------------------

    def conclude(self, run_status: str, database: Database) -> None:
        print(f"Concluding run {self.run_id}: status={run_status}")
        try:
            result_list = InternalS3Client.from_config().list_objects(config.get_internal_s3_bucket(),
                                                                      self.results_prefix)
        except Exception as e:
            print(f"Warning: could not list results of {self.run_id}: {e!r}")
            result_list = []
        manifest = {
            "run_id": self.run_id,
            "analysis_id": self.analysis_id,
            "end_status": run_status,
            "list_objects": result_list,
            "started_at": self.time_created,
            "finished_at": time.time()
        }
        database.update_nf_run(self.run_id, run_status=run_status, manifest=manifest)

        # Inform analysis
        try:
            AnalysisClient(self.analysis_id).inform_analysis(manifest)
            print(f"Informed analysis {self.analysis_id} about run {self.run_id}")
            self.delete(database)
        except Exception as e:
            print(f"Warning: could not inform analysis {self.analysis_id} about run {self.run_id}: {e!r}")

    def _input_args(self, inputs: list[InputRef], kong_apikey: str | None, kong_datastore: str | None) -> list[str]:
        """`--<param_name> <url>` for each input.

        The launcher signs nothing: Kong's key-auth authenticates the apikey, its acl plugin enforces project
        isolation, and the s3-gateway plugin signs the upstream request. Both values come from the caller,
        which provisioned them via the hub adapter (the datastore's Kong service name is admin-chosen, so it
        cannot be derived from project_id).
        """
        for name, value in (("kong_apikey", kong_apikey), ("kong_datastore", kong_datastore)):
            if not value:
                raise HTTPException(status_code=400,
                                    detail=f"{name} is required in the request body when inputs are provided")
        args = []
        for inp in inputs:
            if inp.samplesheet:
                # Workers read the small rewritten sheet from the internal store; its path cells point at Kong
                sheet = KongUtils.rewrite_samplesheet(KongUtils.fetch(kong_datastore, inp.key, kong_apikey),
                                                      kong_datastore,
                                                      kong_apikey)
                key = f"{config.run_prefix(self.run_id)}/inputs/{inp.key.rsplit('/', 1)[-1]}"
                url = InternalS3Client.from_config().put_object(config.get_internal_s3_bucket(), key, sheet)
            else:
                url = KongUtils.worker_url(kong_datastore, inp.key, kong_apikey)
            args += [f"--{inp.param_name}", url]
        return args
