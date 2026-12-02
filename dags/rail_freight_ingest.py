"""DAG : 6 CSV bruts -> bronze -> silver -> entrepôt PostgreSQL (dbt) -> meta, journalisé de bout en bout.

Tâches :
  bronze     copie brute de chaque source + empreinte + date d'ingestion (idempotent) ; indicateurs
  silver     transformation, valeurs manquantes, contrôles de cohérence et de volume ; indicateurs avant/après
  warehouse  staging (COPY) -> dbt build (seeds, dimensions, faits, marts, tests) dans des schémas
             __next -> publication atomique de dwh et marts si tous les tests sont passés
  finalize   clôture de l'exécution, tableau avant/après, publication dans le schéma meta

Le run_id Airflow sert d'identifiant d'exécution : les quatre tâches (processus séparés) écrivent
dans le même manifeste data/runs/<run_id>/ et le même journal logs/pipeline/<run_id>.log.
En cas d'échec d'une tâche, le rappel on_failure_callback clôt l'exécution en échec et la publie.

Prérequis : les six CSV dans data/raw/ (motifs dans src/rail_pipeline/sources.py) ; dbt installé dans
/opt/dbt_venv (image Docker). Déclenchement manuel depuis l'interface.
La logique est dans src/rail_pipeline/ (PYTHONPATH défini dans docker-compose.yml).
"""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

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
    tags=["rail", "bronze", "silver", "dbt"],
)
def rail_freight_ingest():
    @task
    def bronze() -> dict[str, str]:
        from rail_pipeline.pipeline import stage_bronze

        return stage_bronze(_ctx())

    @task
    def silver(bronze_paths: dict[str, str]) -> dict[str, int]:
        from rail_pipeline.pipeline import stage_silver

        return stage_silver(_ctx(), bronze_paths)

    @task
    def warehouse(_silver_rows: dict[str, int]) -> dict[str, int]:
        from rail_pipeline.pipeline import stage_warehouse

        return stage_warehouse(_ctx(), _engine())

    @task
    def finalize(_loaded: dict[str, int]) -> None:
        from rail_pipeline.pipeline import log_comparison, publish

        ctx = _ctx()
        log_comparison(ctx)
        ctx.finish("succes")
        publish(ctx, _engine())

    finalize(warehouse(silver(bronze())))


rail_freight_ingest()
