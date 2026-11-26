import uvicorn
from fastapi import APIRouter, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from flame_nextflow import config
from flame_nextflow.resources.database.db_models import NextflowRunDB
from flame_nextflow.resources.database.entity import Database
from flame_nextflow.resources.nextflow_run.entity import (RESULTS_DIR,
                                               CreateNextflowRun,
                                               ConcludeNextflowRun,
                                               DeleteNextflowRun,
                                               NextflowRunEntity)
from flame_nextflow.storage.forward import normalize_key
from flame_nextflow.storage.internal_minio import InternalMinioClient


class FlameNextflowAPI:
    def __init__(self, database: Database) -> None:
        self.database = database
        self.app = FastAPI(title="FLAME Nextflow Job Launcher",
                           docs_url="/api/docs",
                           redoc_url="/api/redoc",
                           openapi_url="/api/v1/openapi.json")
        self.app.add_middleware(CORSMiddleware,
                                allow_origins=["http://localhost:8080/"],
                                allow_credentials=True,
                                allow_methods=["*"],
                                allow_headers=["*"])

        # TODO: decide on auth; flame_nextflow.api.oauth.valid_access_token is ready to be added as a dependency
        router = APIRouter()

        # called by Analysis
        router.add_api_route("/run", self.run_call, methods=["POST"])
        router.add_api_route("/delete", self.interrupt_call, methods=["POST"])
        router.add_api_route("/token_refresh", self.token_refresh, methods=["POST"])

        # called by NextFlow Launcher
        router.add_api_route("/conclude", self.conclude_call, methods=["POST"])

        self.app.include_router(router, prefix="/nextflow")

    def serve(self) -> None:
        uvicorn.run(self.app, host="0.0.0.0", port=8000)

    def run_call(self, body: CreateNextflowRun):
        # Calls from an analysis pass its nginx sidecar, which sets this header from the analysis config
        # and overwrites any client value, so it takes precedence over the self-reported body field.
        nf_run = NextflowRunEntity(analysis_id=body.analysis_id,
                                   keycloak_token=body.keycloak_token,
                                   pipeline_name=body.pipeline_name,
                                   run_args=body.run_args,
                                   forward_spec=body.forward.model_dump() if body.forward else None)
        return nf_run.start(self.database, body.inputs, body.kong_apikey, body.kong_datastore)

    def delete_call(self, body: DeleteNextflowRun):
        # delete all
        if body.analysis_id is not None:
             return NextflowRunEntity.from_database_with_analysis_id(self.database, body.analysis_id).delete()
        raise HTTPException(status_code=404, detail="Item not found")

    def token_refresh(self, body: DeleteNextflowRun):
        # delete all
        if body.analysis_id is not None:
             return NextflowRunEntity.from_database_with_analysis_id(self.database, body.analysis_id).delete()
        raise HTTPException(status_code=404, detail="Item not found")

    def conclude_call(self, body: ConcludeNextflowRun):
        nf_run = NextflowRunEntity.from_database(body.run_id, self.database)
        nf_run.conclude(body.run_status, body.storage_location, self.database)
        return {'status': f"Nextflow run with id={body.run_id} concluded."}

    def health_call(self):
        return {'status': "ok"}
