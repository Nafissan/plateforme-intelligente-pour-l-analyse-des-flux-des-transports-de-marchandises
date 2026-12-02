"""Couche bronze : ingestion des fichiers sources bruts, sans aucune transformation des valeurs.

Principes (identiques pour les six sources, voir sources.py) :
- Tout est lu en texte : "nd", "secret", les cellules vides et les zéros initiaux ("01")
  sont conservés exactement comme dans la source. Le nettoyage appartient à la couche silver.
- Chaque ligne reçoit des métadonnées de traçabilité : fichier source, empreinte SHA-256,
  numéro de ligne, date et heure d'ingestion (UTC).
- Ingestion idempotente : un fichier déjà ingéré (même empreinte) n'est pas réécrit, sauf avec force=True.
  Un fichier source modifié produit une nouvelle partition : l'historique est conservé.
- Chaque exécution ajoute une ligne au journal d'ingestion commun (data/bronze/_ingestion_log.csv).
- La structure est vérifiée avant toute écriture : séparateur, colonnes attendues, encodage, fichier non vide.

Organisation :
    data/bronze/<source>/source=<empreinte 16 car.>/data.parquet
    data/bronze/_ingestion_log.csv
"""
from __future__ import annotations

import csv
import hashlib
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from rail_pipeline.sources import SOURCES
from rail_pipeline.storage import DEFAULT_SOURCE, bronze_dir, bronze_root, write_parquet

EXPECTED_COLUMNS = list(SOURCES[DEFAULT_SOURCE].colonnes)  # fichier annuel (compatibilité)
LOG_COLUMNS = ["ingested_at", "source_id", "source_file", "source_sha256", "rows", "status", "bronze_path"]


@dataclass
class IngestionResult:
    ingested_at: str
    source_id: str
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
    return bronze_root() / "_ingestion_log.csv"


def partition_path(sha256: str, source_id: str = DEFAULT_SOURCE) -> Path:
    return bronze_dir(source_id) / f"source={sha256[:16]}" / "data.parquet"


def read_raw_csv(path: Path, source_id: str = DEFAULT_SOURCE) -> pd.DataFrame:
    """Lit un fichier source en texte brut et vérifie sa structure (colonnes attendues, séparateur)."""
    source = SOURCES[source_id]
    path = Path(path)
    try:
        df = pd.read_csv(path, sep=source.sep, dtype=str, keep_default_na=False, encoding="utf-8")
    except UnicodeDecodeError as err:
        raise ValueError(f"{path.name} n'est pas encodé en UTF-8 : {err}") from err

    expected = list(source.colonnes)
    if list(df.columns) != expected:
        missing = [c for c in expected if c not in df.columns]
        extra = [c for c in df.columns if c not in expected]
        raise ValueError(
            f"Structure inattendue dans {path.name} pour la source {source_id} (séparateur {source.sep!r} attendu). "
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


def ingest_raw_file(source: Path | str, source_id: str = DEFAULT_SOURCE, force: bool = False) -> IngestionResult:
    """Copie un fichier source brut dans la couche bronze et journalise l'exécution."""
    if source_id not in SOURCES:
        raise ValueError(f"Source inconnue : {source_id} (connues : {sorted(SOURCES)})")
    source = Path(source)
    if not source.is_file():
        raise FileNotFoundError(f"Fichier source introuvable : {source}")

    sha = sha256_of(source)
    target = partition_path(sha, source_id)
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()

    if target.exists() and not force:
        rows = len(pd.read_parquet(target, columns=["_row_number"]))
        result = IngestionResult(now, source_id, source.name, sha, rows, "deja_ingere", str(target))
    else:
        df = read_raw_csv(source, source_id)
        df.insert(0, "_row_number", range(1, len(df) + 1))  # ligne de données, en-tête exclu
        df["_source_file"] = source.name
        df["_source_sha256"] = sha
        df["_ingested_at"] = pd.Timestamp(now)
        write_parquet(df, target)
        result = IngestionResult(now, source_id, source.name, sha, len(df), "ingere", str(target))

    _append_log(result)
    return result


def read_ingestion_log() -> pd.DataFrame:
    path = log_path()
    if not path.exists():
        return pd.DataFrame(columns=LOG_COLUMNS)
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def latest_partition(source_id: str = DEFAULT_SOURCE) -> Path:
    """Partition bronze de la dernière ingestion journalisée d'une source."""
    log = read_ingestion_log()
    log = log[log["source_id"] == source_id]
    if log.empty:
        raise FileNotFoundError(f"Aucune ingestion bronze pour la source {source_id} : lancez d'abord bronze_ingest.py")
    path = partition_path(log.iloc[-1]["source_sha256"], source_id)
    if not path.exists():
        raise FileNotFoundError(f"Partition bronze absente : {path}")
    return path


def read_bronze(path: Path | str | None = None, source_id: str = DEFAULT_SOURCE) -> pd.DataFrame:
    return pd.read_parquet(path or latest_partition(source_id))
