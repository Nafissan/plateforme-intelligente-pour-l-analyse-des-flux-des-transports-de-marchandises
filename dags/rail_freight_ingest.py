"""DAG : CSV brut -> bronze -> silver -> gold (PostgreSQL) -> meta, journalisé de bout en bout.

Tâches :
  bronze     copie brute + empreinte + date d'ingestion (idempotent) ; indicateurs source et bronze
  silver     transformation, valeurs manquantes, contrôles ; indicateurs avant/après
  gold       schéma gold recréé en une transaction (faits, dimensions, vues d'indicateurs)
  finalize   clôture de l'exécution, tableau avant/après, publication dans le schéma meta

Le run_id Airflow sert d'identifiant d'exécution : les quatre tâches (processus séparés) écrivent
dans le même manifeste data/runs/<run_id>/ et le même journal logs/pipeline/<run_id>.log.
En cas d'échec d'une tâche, le rappel on_failure_callback clôt l'exécution en échec et la publie.

Prérequis : le CSV dans data/raw/ (voir RAW_CSV). Déclenchement manuel depuis l'interface.
La logique est dans src/rail_pipeline/ (PYTHONPATH défini dans docker-compose.yml).
"""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from rail_pipeline.storage import raw_dir

RAW_CSV = raw_dir() / "Rail-transport-de-marchandises-par-annee_2025-01.csv"
CONN_ID = "rail_db"


def _engine():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CONN_ID).get_sqlalchemy_engine()


def _ctx(run_id: str | None = None):
    from rail_pipeline.run_context import RunContext

    return RunContext(run_id or get_current_context()["run_id"])


def _on_failure(context) -> None:
    """Clôt l'exécution en échec et tente de la publier dans meta (la base peut être la cause)."""
    from rail_pipeline.pipeline import publish

    ctx = _ctx(context["run_id"])
    ctx.finish("echec", f"tâche {context['task_instance'].task_id} : {context.get('exception')}")
    try:
        publish(ctx, _engine())
    except Exception as err:
        ctx.log.warning("Publication de l'échec dans meta impossible : %s", err)


@dag(
    dag_id="rail_freight_ingest",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    default_args={"on_failure_callback": _on_failure},
    tags=["rail", "bronze", "silver", "gold"],
)
def rail_freight_ingest():
    @task
    def bronze() -> str:
        from rail_pipeline.pipeline import stage_bronze

        return stage_bronze(_ctx(), RAW_CSV)

    @task
    def silver(bronze_path: str) -> dict[str, int]:
        from rail_pipeline.pipeline import stage_silver

        return stage_silver(_ctx(), bronze_path)

    @task
    def gold(expected_rows: dict[str, int]) -> dict[str, int]:
        from rail_pipeline.pipeline import stage_gold

        return stage_gold(_ctx(), _engine(), expected_rows)

    @task
    def finalize(_loaded: dict[str, int]) -> None:
        from rail_pipeline.pipeline import log_comparison, publish

        ctx = _ctx()
        log_comparison(ctx)
        ctx.finish("succes")
        publish(ctx, _engine())

    finalize(gold(silver(bronze())))


rail_freight_ingest()
