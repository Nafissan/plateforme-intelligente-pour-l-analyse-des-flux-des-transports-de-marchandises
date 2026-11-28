"""Couche gold : chargement du modèle en étoile dans PostgreSQL, et publication des exécutions.

Schéma `gold`, reconstruit en une seule transaction, dans cet ordre :
  1. DDL des dimensions et de la table de faits (sql/gold/ddl/01, 02) : types, clés, contraintes CHECK ;
  2. chargement par COPY (le plus rapide de PostgreSQL) : dimensions, puis faits ;
  3. index (sql/gold/ddl/03), créés après le chargement : plus rapide que ligne à ligne ;
  4. agrégats d'analyse : vues matérialisées indexées (sql/gold/agg/) ;
  5. ANALYZE : statistiques à jour pour le planificateur de requêtes ;
  6. contrôles de cohérence avec le silver (gold_checks.py).
Un échec à n'importe quelle étape annule tout : le gold précédent reste en place, intact, et un
lecteur ne voit jamais un état partiel ou incohérent.

Le modèle (dimensions, faits, membres « Tous », clés) est décrit dans gold_model.py.

Schéma `meta` (traçabilité, conservé d'une exécution à l'autre) :
- pipeline_runs : une ligne par exécution (statut, durées, empreintes du code et de la source) ;
- dq_metrics : indicateurs qualité de chaque étape, pour chaque exécution ;
- v_dq_avant_apres : ces indicateurs en colonnes, une par étape ;
- ingestion_log : chaque ingestion bronze ; source_files : une ligne par fichier source.
  Pour dater un fait du gold, joindre plutôt `gold.dim_source` (source_id), une ligne par source.
"""
from __future__ import annotations

import io
import json
import logging
import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, inspect, text

from rail_pipeline.bronze import read_ingestion_log
from rail_pipeline.gold_checks import GoldConsistencyError, run_checks
from rail_pipeline.gold_model import COLUMNS, LOAD_ORDER, NIVEAUX, build_model
from rail_pipeline.run_context import LOGGER_NAME
from rail_pipeline.silver_transform import MEASURES
from rail_pipeline.storage import read_parquet

GOLD, META = "gold", "meta"
SQL_DIR = Path(__file__).resolve().parent / "sql"
SILVER_DIMS = ["dim_type_trafic", "dim_marchandise_nst", "dim_rid"]
log = logging.getLogger(LOGGER_NAME)


def get_engine():
    """Moteur SQLAlchemy construit depuis DATABASE_URL (utilisé hors Airflow)."""
    return create_engine(os.environ["DATABASE_URL"])


def _to_sql(df: pd.DataFrame, name: str, conn, schema: str, if_exists: str) -> None:
    df.to_sql(name, conn, schema=schema, if_exists=if_exists, index=False, method="multi", chunksize=500)


def _run_sql_files(conn, files: list[Path]) -> None:
    for path in files:
        conn.execute(text(path.read_text(encoding="utf-8")))


def _copy(cursor, table: str, df: pd.DataFrame) -> None:
    """Charge un DataFrame par COPY (nécessite psycopg2, le pilote PostgreSQL du projet)."""
    cols = COLUMNS[table]
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep="\\N", date_format="%Y-%m-%d")
    buf.seek(0)
    cursor.copy_expert(f"COPY {GOLD}.{table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def agg_views() -> list[str]:
    return [p.stem[3:] for p in sorted((SQL_DIR / "gold" / "agg").glob("*.sql"))]  # "01_agg_x" -> "agg_x"


def load_gold(paths: dict[str, Path], engine) -> dict:
    """Recrée le schéma gold à partir des fichiers silver.

    Retourne {"rows": lignes par table et agrégat, "stats": statistiques des faits par niveau,
    "checks": contrôles de cohérence}. Lève GoldConsistencyError (et annule tout) si un contrôle échoue.
    """
    frames = {name: read_parquet(path) for name, path in paths.items()}
    missing = set(NIVEAUX + SILVER_DIMS) - set(frames)
    if missing:
        raise ValueError(f"Tables silver manquantes : {sorted(missing)}")
    facts = {n: frames[n] for n in NIVEAUX}
    silver_dims = {n: frames[n] for n in SILVER_DIMS}
    model = build_model(facts, silver_dims, read_ingestion_log())
    ddl = sorted((SQL_DIR / "gold" / "ddl").glob("*.sql"))

    with engine.begin() as conn:  # une seule transaction : tout ou rien
        conn.execute(text(f"DROP SCHEMA IF EXISTS {GOLD} CASCADE"))
        conn.execute(text(f"CREATE SCHEMA {GOLD}"))
        _run_sql_files(conn, [p for p in ddl if "index" not in p.stem])

        cursor = conn.connection.cursor()  # même connexion, donc même transaction
        for table in LOAD_ORDER:
            _copy(cursor, table, model[table])
        log.info("Gold : %s", ", ".join(f"{t} {len(model[t])}" for t in LOAD_ORDER))

        _run_sql_files(conn, [p for p in ddl if "index" in p.stem])
        _run_sql_files(conn, sorted((SQL_DIR / "gold" / "agg").glob("*.sql")))
        conn.execute(text(f"ANALYZE {', '.join(f'{GOLD}.{t}' for t in LOAD_ORDER)}"))

        checks = run_checks(conn, facts, silver_dims)
        levels = {"ok": logging.INFO, "non_evalue": logging.WARNING, "echec": logging.ERROR}
        for c in checks:
            log.log(levels[c["statut"]], "Contrôle gold %s : %s (%d groupes%s)", c["statut"], c["controle"],
                    c["groupes_compares"], f", {c['detail']}" if c["detail"] else "")
        failed = [c for c in checks if c["statut"] == "echec"]
        # un contrôle non évalué (aucune donnée à comparer, ex. mesure absente de la source) est signalé
        # et compté comme non réussi dans les indicateurs, mais ne bloque pas : comme au silver
        if failed:
            raise GoldConsistencyError(f"{len(failed)} contrôle(s) gold en échec : {[c['controle'] for c in failed]}")

        rows = {t: conn.execute(text(f"SELECT COUNT(*) FROM {GOLD}.{t}")).scalar() for t in LOAD_ORDER + agg_views()}
        measure_cols = ", ".join(f"COUNT({m}) AS {m}" for m in MEASURES)
        by_level = conn.execute(text(f"SELECT niveau_agregation, COUNT(*), {measure_cols} "
                                     f"FROM {GOLD}.fait_transport GROUP BY niveau_agregation")).fetchall()

    # statistiques par niveau, seulement pour les mesures qui existent à ce niveau dans le silver
    stats = {}
    for niveau, n, *non_null in by_level:
        stats[niveau] = {"nb_lignes": n, "non_nuls": {m: v for m, v in zip(MEASURES, non_null)
                                                      if m in facts[niveau].columns}}
    return {"rows": rows, "stats": stats, "checks": checks}


def source_files(log: pd.DataFrame) -> pd.DataFrame:
    """Une ligne par fichier source (empreinte) : dates de première et dernière ingestion."""
    cols = ["source_sha256", "source_file", "rows", "first_ingested_at", "last_ingested_at", "runs"]
    if log.empty:
        return pd.DataFrame(columns=cols)
    log = log.sort_values("ingested_at")  # dates ISO 8601 en UTC : l'ordre texte est l'ordre chronologique
    return (log.groupby("source_sha256", as_index=False)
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
        "source_file": manifest.get("source", {}).get("file"),
        "source_sha256": manifest.get("source", {}).get("sha256"),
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
            _to_sql(df, table, conn, META, "append")
        if "dq_metrics" in set(inspect(conn).get_table_names(schema=META)):
            conn.execute(text((SQL_DIR / "meta" / "v_dq_avant_apres.sql").read_text(encoding="utf-8")))
