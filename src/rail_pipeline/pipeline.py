"""Étapes du pipeline, chacune journalisée, chronométrée et mesurée (indicateurs qualité avant/après).

    stage_bronze     data/raw (6 fichiers) -> bronze       indicateurs : source, bronze (+ fidélité)
    stage_silver     bronze -> silver (+ contrôles)       indicateurs : silver_transform, silver_valeurs_manquantes
    stage_warehouse  silver -> staging -> dbt -> dwh, marts (PostgreSQL)   indicateurs : gold (tests dbt)
    publish          manifeste + indicateurs -> schéma meta

Utilisées par src/scripts/run_pipeline.py (un seul processus) et par le DAG Airflow (une tâche par
étape, reliées par le run_id).
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from rail_pipeline import bronze, dq_metrics
from rail_pipeline.run_context import RunContext, latest_manifest
from rail_pipeline.silver import build_silver, silver_tables
from rail_pipeline.sources import SOURCES, find_source_file


def stage_bronze(ctx: RunContext, raw_directory: Path | str | None = None, force: bool = False) -> dict[str, str]:
    """Ingère le dernier fichier de chaque source ; retourne {source_id: partition bronze}."""
    paths, sources, metrics = {}, {}, []
    with ctx.stage("bronze") as details:
        for sid in SOURCES:
            file = find_source_file(sid, Path(raw_directory) if raw_directory else None)
            source = bronze.read_raw_csv(file, sid)  # refuse une source mal structurée
            result = bronze.ingest_raw_file(file, sid, force=force)
            bronze_df = bronze.read_bronze(result.bronze_path)
            metrics += [dq_metrics.profile_raw(source, "source", sid),
                        dq_metrics.profile_raw(bronze_df, "bronze", sid),
                        dq_metrics.bronze_fidelity(source, bronze_df, sid)]
            paths[sid] = result.bronze_path
            sources[sid] = {"file": result.source_file, "sha256": result.source_sha256, "rows": result.rows,
                            "status": result.status}
            ctx.log.info("Bronze %s : %s, %d lignes, sha256 %s", sid, result.status, result.rows,
                         result.source_sha256[:16])
        ctx.add_metrics(pd.concat(metrics, ignore_index=True))
        ctx.set("sources", sources)
        details.update(sources={sid: s["status"] for sid, s in sources.items()},
                       rows={sid: s["rows"] for sid, s in sources.items()})
    return paths


def stage_silver(ctx: RunContext, bronze_paths: dict[str, str] | None = None) -> dict[str, int]:
    """Construit le silver ; le contrôle de volume compare au profil de la dernière exécution réussie."""
    with ctx.stage("silver") as details:
        previous = latest_manifest("succes")
        previous_volume = (previous or {}).get("volume_profile")
        if previous_volume:
            ctx.log.info("Contrôle de volume par rapport à l'exécution %s", previous["run_id"])
        result = build_silver(bronze_paths, previous_volume=previous_volume)
        ctx.add_metrics(result["metrics"])
        if not ctx.manifest.get("sources"):  # silver lancé seul : sources connues par le bronze
            ctx.set("sources", {sid: {"sha256": sha} for sid, sha in result["sources"].items()})
        ctx.set("volume_profile", result["volume_profile"])
        ctx.set("previous_volume_profile", previous_volume)  # pour rejouer le silver à l'identique
        ctx.set("outputs", {**ctx.manifest.get("outputs", {}), "silver": result["hashes"]})
        details.update(rows=result["rows"],
                       alertes_volume=[f"{c['table']} : {c['detail']}" for c in result["report"]["controles_volume"]
                                       if c["statut"] == "alerte"])
    return result["rows"]


def stage_warehouse(ctx: RunContext, engine) -> dict[str, int]:
    """Charge le staging, construit l'entrepôt avec dbt dans des schémas __next, puis les publie."""
    from rail_pipeline import dbt_runner
    from rail_pipeline.staging import load_staging

    with ctx.stage("gold") as details:
        shas = {sid: s["sha256"] for sid, s in ctx.manifest.get("sources", {}).items()}
        staging_rows = load_staging(silver_tables(), shas, engine)
        dbt_runner.drop_next_schemas(engine)
        url = engine.url.render_as_string(hide_password=False)
        try:
            results = dbt_runner.run_dbt(url, ctx.dir / "dbt")
        finally:
            tests = [r for r in _dbt_results(ctx) if r["type"] == "test"]
            if tests:
                ctx.add_metrics(dq_metrics.dbt_tests_metrics(tests))
        dbt_runner.swap_schemas(engine)
        rows = dbt_runner.row_counts(engine)
        tests = [r for r in results if r["type"] == "test"]
        ctx.add_metrics(pd.concat([dq_metrics.profile_gold(rows, staging_rows), dq_metrics.dbt_tests_metrics(tests)],
                                  ignore_index=True))
        details.update(tables=len(rows), tests_dbt=f"{sum(r['status'] == 'pass' for r in tests)}/{len(tests)} OK")
        ctx.log.info("Entrepôt : %d tables dwh, %d tables marts, %d tests dbt réussis",
                     sum(t.startswith("dwh.") for t in rows), sum(t.startswith("marts.") for t in rows),
                     sum(r["status"] == "pass" for r in tests))
    return rows


def _dbt_results(ctx: RunContext) -> list[dict]:
    from rail_pipeline.dbt_runner import parse_run_results

    path = ctx.dir / "dbt" / "target" / "run_results.json"
    return parse_run_results(path) if path.exists() else []


def log_comparison(ctx: RunContext) -> None:
    """Écrit le tableau avant/après dans le journal et dans le dossier de l'exécution."""
    metrics = ctx.metrics()
    if metrics.empty:
        return
    table = dq_metrics.compare_stages(metrics)
    table.to_csv(ctx.dir / "dq_avant_apres.csv")
    key = table.index.get_level_values("indicateur").str.match(r"^(nb_lignes|taux_completude|nb_secret|nb_agregats)")
    ctx.log.info("Indicateurs qualité avant/après (extrait ; tableau complet dans dq_avant_apres.csv) :\n%s",
                 table[key].to_string(float_format=lambda v: f"{v:,.4g}"))


def publish(ctx: RunContext, engine) -> None:
    from rail_pipeline.meta import publish_run

    publish_run(ctx.manifest, ctx.metrics(), engine)
    ctx.log.info("Exécution publiée dans le schéma meta")
