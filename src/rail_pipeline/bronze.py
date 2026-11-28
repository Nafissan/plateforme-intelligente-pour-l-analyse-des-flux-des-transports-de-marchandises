"""Couche bronze : ingestion du CSV brut, sans aucune transformation des valeurs.

Principes :
- Tout est lu en texte : "nd", "secret", les cellules vides et les zéros initiaux ("01")
  sont conservés exactement comme dans la source. Le nettoyage appartient à la couche silver.
- Chaque ligne reçoit des métadonnées de traçabilité : fichier source, empreinte SHA-256,
  numéro de ligne, date et heure d'ingestion (UTC).
- Ingestion idempotente : un fichier déjà ingéré (même empreinte) n'est pas réécrit, sauf avec force=True.
  Un fichier source modifié produit une nouvelle partition : l'historique est conservé.
- Chaque exécution ajoute une ligne au journal d'ingestion (_ingestion_log.csv).

Organisation :
    data/bronze/rail_freight/source=<empreinte 16 car.>/data.parquet
    data/bronze/rail_freight/_ingestion_log.csv
"""
from __future__ import annotations

import csv
import hashlib
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from rail_pipeline.storage import bronze_dir, write_parquet

EXPECTED_COLUMNS = [
    "ANNEE", "TYPE_CODE", "TYPE_LIBELLE", "NST_2_CODE", "NST_2_LIBELLE",
    "MOIS", "RID_CODE", "RID_LIBELLE", "TONNES", "TKM", "TRAINSKM",
]
LOG_COLUMNS = ["ingested_at", "source_file", "source_sha256", "rows", "status", "bronze_path"]


@dataclass
class IngestionResult:
    ingested_at: str
    source_file: str
    source_sha256: str
    rows: int
    status: str  # "ingere" | "deja_ingere"
    bronze_path: str


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def log_path() -> Path:
    return bronze_dir() / "_ingestion_log.csv"


def partition_path(sha256: str) -> Path:
    return bronze_dir() / f"source={sha256[:16]}" / "data.parquet"


def read_raw_csv(path: Path) -> pd.DataFrame:
    """Lit le CSV source en texte brut et vérifie sa structure (colonnes attendues, séparateur)."""
    try:
        df = pd.read_csv(path, sep=";", dtype=str, keep_default_na=False, encoding="utf-8")
    except UnicodeDecodeError as err:
        raise ValueError(f"{path.name} n'est pas encodé en UTF-8 : {err}") from err

    if list(df.columns) != EXPECTED_COLUMNS:
        missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
        extra = [c for c in df.columns if c not in EXPECTED_COLUMNS]
        raise ValueError(
            f"Structure inattendue dans {path.name} (séparateur ';' attendu). "
            f"Colonnes manquantes : {missing or 'aucune'} ; colonnes en trop : {extra or 'aucune'}"
        )
    if df.empty:
        raise ValueError(f"{path.name} ne contient aucune ligne de données")
    return df


def _append_log(result: IngestionResult) -> None:
    path = log_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    new_file = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=LOG_COLUMNS)
        if new_file:
            writer.writeheader()
        writer.writerow(asdict(result))


def ingest_raw_file(source: Path | str, force: bool = False) -> IngestionResult:
    """Copie le CSV brut dans la couche bronze et journalise l'exécution."""
    source = Path(source)
    if not source.is_file():
        raise FileNotFoundError(f"Fichier source introuvable : {source}")

    sha = sha256_of(source)
    target = partition_path(sha)
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()

    if target.exists() and not force:
        rows = len(pd.read_parquet(target, columns=["_row_number"]))
        result = IngestionResult(now, source.name, sha, rows, "deja_ingere", str(target))
    else:
        df = read_raw_csv(source)
        df.insert(0, "_row_number", range(1, len(df) + 1))  # ligne de données, en-tête exclu
        df["_source_file"] = source.name
        df["_source_sha256"] = sha
        df["_ingested_at"] = pd.Timestamp(now)
        write_parquet(df, target)
        result = IngestionResult(now, source.name, sha, len(df), "ingere", str(target))

    _append_log(result)
    return result


def read_ingestion_log() -> pd.DataFrame:
    path = log_path()
    if not path.exists():
        return pd.DataFrame(columns=LOG_COLUMNS)
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def latest_partition() -> Path:
    """Partition bronze de la dernière ingestion journalisée (point d'entrée par défaut de la couche silver)."""
    log = read_ingestion_log()
    if log.empty:
        raise FileNotFoundError("Aucune ingestion bronze trouvée : lancez d'abord bronze_ingest.py")
    path = partition_path(log.iloc[-1]["source_sha256"])
    if not path.exists():
        raise FileNotFoundError(f"Partition bronze absente : {path}")
    return path


def read_bronze(path: Path | str | None = None) -> pd.DataFrame:
    return pd.read_parquet(path or latest_partition())
