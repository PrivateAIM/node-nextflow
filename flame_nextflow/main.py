from dotenv import find_dotenv, load_dotenv

from flame_nextflow.api.api import FlameNextflowAPI
from flame_nextflow.k8s.utils import load_cluster_config
from flame_nextflow.resources.database.entity import Database
from flame_nextflow.resources.nextflow_run.entity import resume_interrupted_forwards


def main() -> None:
    load_dotenv(find_dotenv())
    load_cluster_config()

    database = Database()
    resume_interrupted_forwards(database)
    FlameNextflowAPI(database).serve()


if __name__ == "__main__":
    main()
