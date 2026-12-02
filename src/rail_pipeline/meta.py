"""Schéma `meta` : traçabilité des exécutions, conservée d'une exécution à l'autre.

- pipeline_runs : une ligne par exécution (statut, durées, empreintes du code et des sources) ;
- dq_metrics : indicateurs qualité de chaque étape, pour chaque exécution ;
- v_dq_avant_apres : ces indicateurs de synthèse en colonnes, une par étape, pour chaque source ;
- ingestion_log : chaque ingestion bronze ; source_files : une ligne par fichier source (empreinte).
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, inspect, text

from rail_pipeline.bronze import read_ingestion_log

META = "meta"
SQL_DIR = Path(__file__).resolve().parent / "sql"


def get_engine():
    """Moteur SQLAlchemy construit depuis DATABASE_URL (utilisé hors Airflow)."""
    return create_engine(os.environ["DATABASE_URL"])


def _to_sql(df: pd.DataFrame, name: str, conn, schema: str, if_exists: str) -> None:
    df.to_sql(name, conn, schema=schema, if_exists=if_exists, index=False, method="multi", chunksize=500)


def source_files(log: pd.DataFrame) -> pd.DataFrame:
    """Une ligne par fichier source (empreinte) : dates de première et dernière ingestion."""
    cols = ["source_id", "source_sha256", "source_file", "rows", "first_ingested_at", "last_ingested_at", "runs"]
    if log.empty:
        return pd.DataFrame(columns=cols)
    log = log.sort_values("ingested_at")  # dates ISO 8601 en UTC : l'ordre texte est l'ordre chronologique
    return (log.groupby(["source_id", "source_sha256"], as_index=False)
               .agg(source_file=("source_file", "last"), rows=("rows", "last"),
                    first_ingested_at=("ingested_at", "first"), last_ingested_at=("ingested_at", "last"),
                    runs=("ingested_at", "size")))[cols]


def run_record(manifest: dict) -> pd.DataFrame:
    env = manifest.get("environment", {})
    stages = {s["name"]: s for s in manifest.get("stages", [])}
    return pd.DataFrame([{
        "run_id": manifest["run_id"],
        "status": manifest["status"],
        "started_at": manifest["started_at"],
        "finished_at": manifest.get("finished_at"),
        "error": manifest.get("error"),
        "sources": json.dumps(manifest.get("sources", {}), ensure_ascii=False, sort_keys=True),
        "code_sha256": manifest.get("code_sha256"),
        "python_version": env.get("python"),
        "stages": ", ".join(f"{n}={s['status']} ({s['duration_s']} s)" for n, s in stages.items()),
        "manifest": json.dumps(manifest, ensure_ascii=False, default=str),
    }])


def publish_run(manifest: dict, metrics: pd.DataFrame, engine) -> None:
    """Enregistre l'exécution et ses indicateurs dans le schéma meta (une exécution rejouée remplace l'ancienne)."""
    log = read_ingestion_log()
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {META}"))
        _to_sql(log, "ingestion_log", conn, META, "replace")
        _to_sql(source_files(log), "source_files", conn, META, "replace")

        existing = set(inspect(conn).get_table_names(schema=META))
        for table, df in (("pipeline_runs", run_record(manifest)), ("dq_metrics", metrics)):
            if df.empty:
                continue
            if table in existing:
                conn.execute(text(f"DELETE FROM {META}.{table} WHERE run_id = :r"), {"r": manifest["run_id"]})
                # colonnes apparues avec une nouvelle version du pipeline : ajoutées, l'historique est conservé
                known = {c["name"] for c in inspect(conn).get_columns(table, schema=META)}
                for col in [c for c in df.columns if c not in known]:
                    conn.execute(text(f'ALTER TABLE {META}.{table} ADD COLUMN "{col}" text'))
            _to_sql(df, table, conn, META, "append")
        if "dq_metrics" in set(inspect(conn).get_table_names(schema=META)):
            conn.execute(text("DROP VIEW IF EXISTS meta.v_dq_avant_apres"))  # ses colonnes ont changé
            conn.execute(text((SQL_DIR / "meta" / "v_dq_avant_apres.sql").read_text(encoding="utf-8")))
