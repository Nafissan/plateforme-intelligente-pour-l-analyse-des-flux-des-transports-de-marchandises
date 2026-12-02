"""Chargement des tables silver dans le schéma PostgreSQL `staging`, point d'entrée de dbt.

Le schéma est recréé en une seule transaction (tout ou rien) :
- une table par fichier silver, mêmes colonnes, types déduits des types pandas, chargée par COPY ;
- `staging.sources` : une ligne par source (dernière partition bronze lue par le silver), pour dim_source.
Aucune transformation ici : toutes les règles métier sont soit dans le silver (Python), soit dans dbt (SQL).
"""
from __future__ import annotations

import io
import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from rail_pipeline.bronze import read_ingestion_log
from rail_pipeline.run_context import LOGGER_NAME
from rail_pipeline.sources import SOURCES
from rail_pipeline.storage import read_parquet

STAGING = "staging"
log = logging.getLogger(LOGGER_NAME)


def pg_type(dtype) -> str:
    s = str(dtype)
    if s in ("Int64", "int64", "Int32", "int32"):
        return "bigint"
    if s.startswith("float") or s.startswith("Float"):
        return "double precision"
    if s.startswith("datetime64"):
        return "timestamp"
    if s in ("bool", "boolean"):
        return "boolean"
    return "text"


def _create_and_copy(cursor, name: str, df: pd.DataFrame) -> None:
    cols = ", ".join(f'"{c}" {pg_type(t)}' for c, t in df.dtypes.items())
    cursor.execute(f'CREATE TABLE {STAGING}."{name}" ({cols})')
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="\\N", date_format="%Y-%m-%d %H:%M:%S")
    buf.seek(0)
    cursor.copy_expert(f'COPY {STAGING}."{name}" FROM STDIN WITH (FORMAT csv, NULL \'\\N\')', buf)


def sources_table(shas: dict[str, str]) -> pd.DataFrame:
    """Une ligne par source utilisée : empreinte, fichier, lignes, première ingestion de ce fichier."""
    ingestion = read_ingestion_log()
    rows = []
    for sid, sha in sorted(shas.items()):
        hist = ingestion[(ingestion["source_id"] == sid) & (ingestion["source_sha256"] == sha)].sort_values("ingested_at")
        first = hist.iloc[0] if len(hist) else None
        rows.append({"source_id": sid, "source_titre": SOURCES[sid].titre, "producteur": SOURCES[sid].producteur,
                     "source_sha256": sha,
                     "source_fichier": None if first is None else first["source_file"],
                     "nb_lignes_source": None if first is None else int(first["rows"]),
                     "premiere_ingestion": None if first is None else first["ingested_at"]})
    df = pd.DataFrame(rows)
    df["nb_lignes_source"] = df["nb_lignes_source"].astype("Int64")
    return df


def load_staging(paths: dict[str, Path], shas: dict[str, str], engine) -> dict[str, int]:
    """Recrée le schéma staging ; retourne le nombre de lignes chargées par table."""
    frames = {name: read_parquet(p) for name, p in sorted(paths.items())}
    frames["sources"] = sources_table(shas)
    with engine.begin() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {STAGING} CASCADE"))
        conn.execute(text(f"CREATE SCHEMA {STAGING}"))
        cursor = conn.connection.cursor()  # même connexion, donc même transaction
        for name, df in frames.items():
            _create_and_copy(cursor, name, df)
        counts = {name: conn.execute(text(f'SELECT COUNT(*) FROM {STAGING}."{name}"')).scalar() for name in frames}
        conn.execute(text(f"ANALYZE"))
    bad = {n: (len(frames[n]), c) for n, c in counts.items() if c != len(frames[n])}
    if bad:
        raise RuntimeError(f"Chargement staging incomplet (attendu, chargé) : {bad}")
    log.info("Staging : %d tables, %d lignes", len(counts), sum(counts.values()))
    return counts
