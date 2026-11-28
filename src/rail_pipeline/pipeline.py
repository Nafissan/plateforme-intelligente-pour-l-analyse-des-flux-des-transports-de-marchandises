"""Étapes du pipeline, chacune journalisée, chronométrée et mesurée (indicateurs qualité avant/après).

    stage_bronze   source -> bronze      indicateurs : source, bronze (+ fidélité bronze/source)
    stage_silver   bronze -> silver      indicateurs : silver_transform, silver_valeurs_manquantes
    stage_gold     silver -> PostgreSQL  indicateurs : gold (+ fidélité gold/silver)
    publish        manifeste + indicateurs -> schéma meta

Utilisées par src/scripts/run_pipeline.py (un seul processus) et par le DAG Airflow (une tâche par
étape, reliées par le run_id).
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from rail_pipeline import bronze, dq_metrics
from rail_pipeline.run_context import RunContext
from rail_pipeline.silver import build_silver, silver_tables


def stage_bronze(ctx: RunContext, source_file: Path | str, force: bool = False) -> str:
    with ctx.stage("bronze") as details:
        source = bronze.read_raw_csv(Path(source_file))  # refuse une source mal structurée
        result = bronze.ingest_raw_file(source_file, force=force)
        bronze_df = bronze.read_bronze(result.bronze_path)

        metrics = [dq_metrics.profile_raw(source, "source"),
                   dq_metrics.profile_raw(bronze_df, "bronze", "bronze"),
                   dq_metrics.bronze_fidelity(source, bronze_df)]
        ctx.add_metrics(pd.concat(metrics, ignore_index=True))

        ctx.set("source", {"file": result.source_file, "sha256": result.source_sha256, "rows": result.rows})
        details.update(status=result.status, rows=result.rows, bronze_path=result.bronze_path)
        ctx.log.info("Bronze : %s, %d lignes, sha256 %s", result.status, result.rows, result.source_sha256[:16])
    return result.bronze_path


def stage_silver(ctx: RunContext, bronze_path: str) -> dict[str, int]:
    with ctx.stage("silver") as details:
        result = build_silver(bronze_path)
        ctx.add_metrics(result["metrics"])
        if not ctx.manifest.get("source"):  # silver lancé seul : la source est connue par le bronze
            ctx.set("source", {"sha256": result["report"]["source_sha256"]})
        ctx.set("outputs", {**ctx.manifest.get("outputs", {}), "silver": result["hashes"]})
        details.update(rows=result["rows"])
    return result["rows"]


def stage_gold(ctx: RunContext, engine, expected_rows: dict[str, int]) -> dict[str, int]:
    """Charge le modèle en étoile ; les contrôles gold/silver tournent dans la transaction de chargement."""
    from rail_pipeline.gold import load_gold

    with ctx.stage("gold") as details:
        paths = {name: p for name, p in silver_tables().items() if name in expected_rows}
        result = load_gold(paths, engine)  # en cas d'échec : tout est annulé, le gold précédent reste intact
        ctx.add_metrics(pd.concat([dq_metrics.profile_gold(result["stats"], expected_rows),
                                   dq_metrics.gold_checks_metrics(result["checks"])], ignore_index=True))
        details.update(rows=result["rows"],
                       controles=f"{sum(c['statut'] == 'ok' for c in result['checks'])}/{len(result['checks'])} OK")
        n_facts = result["rows"]["fait_transport"]
        ctx.log.info("Gold : %d faits, %d dimensions, %d agrégats", n_facts,
                     sum(1 for t in result["rows"] if t.startswith("dim_")),
                     sum(1 for t in result["rows"] if t.startswith("agg_")))
    return result["rows"]


def log_comparison(ctx: RunContext) -> None:
    """Écrit le tableau avant/après dans le journal et dans le dossier de l'exécution."""
    metrics = ctx.metrics()
    if metrics.empty:
        return
    table = dq_metrics.compare_stages(metrics)
    table.to_csv(ctx.dir / "dq_avant_apres.csv")
    ctx.log.info("Indicateurs qualité avant/après :\n%s", table.to_string(float_format=lambda v: f"{v:,.4g}"))


def publish(ctx: RunContext, engine) -> None:
    from rail_pipeline.gold import publish_run

    publish_run(ctx.manifest, ctx.metrics(), engine)
    ctx.log.info("Exécution publiée dans le schéma meta")
