import os
from typing import Optional

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from .db_models import Base, NextflowRunDB


class Database:
    def __init__(self) -> None:
        conn_uri = (f"postgresql+psycopg2://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}"
                    f"@{os.getenv('POSTGRES_HOST')}:5432/{os.getenv('POSTGRES_DB')}")
        self.engine = create_engine(conn_uri, pool_pre_ping=True, pool_recycle=3600)
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
        Base.metadata.create_all(bind=self.engine)
        self._add_missing_columns()

    def create_nf_run(self,
                      run_id: str,
                      analysis_id: str,
                      time_created: float) -> NextflowRunDB:
        nf_run = NextflowRunDB(run_id=run_id,
                               analysis_id=analysis_id,
                               time_created=time_created)
        with self.SessionLocal() as session:
            session.add(nf_run)
            session.commit()
            session.refresh(nf_run)
        return nf_run

    def get_nf_run_by_run_id(self, run_id: str) -> Optional[NextflowRunDB]:
        with self.SessionLocal() as session:
            return (
                session
                .query(NextflowRunDB)
                .filter_by(run_id=run_id)
                .order_by(NextflowRunDB.time_created.desc())
                .first()
            )

    def get_nf_run_by_analysis_id(self, analysis_id: str) -> Optional[NextflowRunDB]:
        with self.SessionLocal() as session:
            return (
                session
                .query(NextflowRunDB)
                .filter_by(analysis_id=analysis_id)
                .order_by(NextflowRunDB.time_created.desc())
                .first()
            )

    def update_nf_run(self, run_id: str, **fields) -> None:
        with self.SessionLocal() as session:
            session.query(NextflowRunDB).filter_by(run_id=run_id).update(fields)
            session.commit()

    def delete_nf_run(self, run_id: str) -> None:
        with self.SessionLocal() as session:
            nf_run = (
                session.query(NextflowRunDB)
                .filter_by(**{"run_id": run_id})
                .all()
            )
            for run in nf_run:
                if run:
                    session.delete(run)
                    session.commit()

    def _add_missing_columns(self) -> None:
        """create_all does not alter existing tables; add the result-handling columns to older databases."""
        with self.engine.begin() as conn:
            for column in ("run_status VARCHAR", "manifest JSON"): # TODO: Add other columns
                conn.execute(text(f"ALTER TABLE nextflow_runs ADD COLUMN IF NOT EXISTS {column}"))
