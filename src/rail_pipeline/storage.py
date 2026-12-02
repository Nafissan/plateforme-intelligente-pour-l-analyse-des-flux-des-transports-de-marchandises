"""Emplacements des données et lecture/écriture Parquet (stockage local, dossier data/).

Architecture en couches (médaillon) :
    data/raw/                CSV sources déposés tels quels (versionnés dans Git)
    data/bronze/<source>/    copie brute en Parquet de chaque source, tout en texte, + métadonnées
    data/silver/             données typées, nettoyées, valeurs manquantes traitées, une table par grain
    data/runs/               une exécution par dossier : manifeste, indicateurs qualité, volumes
    PostgreSQL               schéma staging (silver chargé), puis dwh et marts construits par dbt
Le dossier de base se règle avec DATA_DIR, celui des journaux avec LOG_DIR.
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

DEFAULT_SOURCE = "rail_annuel"


def data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))


def raw_dir() -> Path:
    return data_dir() / "raw"


def bronze_root() -> Path:
    return data_dir() / "bronze"


def bronze_dir(source_id: str = DEFAULT_SOURCE) -> Path:
    return bronze_root() / source_id


def silver_dir() -> Path:
    return data_dir() / "silver"


def runs_dir() -> Path:
    """Un dossier par exécution : manifeste et indicateurs qualité."""
    return data_dir() / "runs"


def log_dir() -> Path:
    return Path(os.environ.get("LOG_DIR", "/opt/airflow/logs/pipeline"))


def write_parquet(df: pd.DataFrame, path: Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # écriture dans un fichier temporaire puis renommage : un fichier n'est jamais lu à moitié écrit
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_parquet(tmp, engine="pyarrow", compression="snappy", index=False)
    tmp.replace(path)
    return path


def write_parquet_tables(tables: dict[str, pd.DataFrame], out_dir: Path) -> dict[str, Path]:
    """Écrit chaque table dans <out_dir>/<nom>.parquet et retourne les chemins."""
    return {name: write_parquet(df, Path(out_dir) / f"{name}.parquet") for name, df in tables.items()}


def read_parquet(path: Path | str) -> pd.DataFrame:
    # numpy_nullable : conserve les entiers avec valeurs manquantes (Int64) au lieu de float
    return pd.read_parquet(path, engine="pyarrow", dtype_backend="numpy_nullable")
