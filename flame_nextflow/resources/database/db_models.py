from sqlalchemy import JSON, Column, Float, Integer, String
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


class NextflowRunDB(Base):
    __tablename__ = "nextflow_runs"
    id = Column(Integer, primary_key=True, index=True)
    analysis_id = Column(String, unique=True, index=True)
    project_id = Column(String, index=True)
    run_id = Column(String, unique=True, index=True)
    time_created = Column(Float, nullable=True)
    # result handling (docs/result-handling-plan.md)
    # run_status = Column(String, nullable=True)
    # manifest = Column(JSON, nullable=True)
