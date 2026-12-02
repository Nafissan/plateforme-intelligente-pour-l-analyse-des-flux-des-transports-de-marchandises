"""Données de test synthétiques et dossiers isolés.

`make_raw()` construit un petit CSV cohérent (mêmes colonnes et mêmes six niveaux d'agrégation que la
source réelle) dont toutes les égalités d'additivité sont exactes. Chaque test part de cette base et
y injecte le défaut qu'il veut vérifier : "nd", "secret", valeur invalide, doublon, incohérence.

Chaque test tourne dans des dossiers temporaires (DATA_DIR, LOG_DIR) : il ne touche jamais data/.
"""
from __future__ import annotations

import hashlib
import shutil
from pathlib import Path

import pandas as pd
import pytest

from rail_pipeline.bronze import EXPECTED_COLUMNS
from rail_pipeline.sources import SOURCES

REAL_RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"
REAL_CSV = REAL_RAW_DIR / "Rail-transport-de-marchandises-par-annee_2025-01.csv"
REAL_FILES = {sid: sorted(REAL_RAW_DIR.glob(s.motif)) for sid, s in SOURCES.items()}
needs_sources = pytest.mark.skipif(not all(REAL_FILES.values()),
                                   reason="les six CSV réels ne sont pas tous dans data/raw/")

TYPES = {"1": "1_National", "2": "2_International Entrant"}
NSTS = {"01": "01_Produits de l'agriculture - de la chasse", "02": "02_Houille et lignite"}
RIDS = {"5.1": "5.1_Matières comburantes", "8": "8_Matières corrosives"}
WEIGHTS = list(range(1, 13))  # profil mensuel : le mois m pèse m / 78
NST_SHARE = {"01": 1, "02": 2}  # parts 1/3 et 2/3 (78 est divisible par 3 : valeurs entières)


@pytest.fixture(autouse=True)
def isolated_dirs(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    (tmp_path / "data" / "raw").mkdir(parents=True)
    return tmp_path


def _base(type_code: str, i: int) -> dict:
    """Valeurs mensuelles de base par type ; la distance moyenne est constante par type."""
    t = (100 + 10 * i) if type_code == "1" else (50 + 5 * i)
    return {"tonnes": t, "tkm": t * (40 if type_code == "1" else 60), "trainskm": 2 * t}


def make_raw(years=(2014, 2015)) -> pd.DataFrame:
    rows = []

    def add(annee, tonnes, tkm, trainskm="", type_code="", nst="", mois="", rid=""):
        rows.append({
            "ANNEE": str(annee), "TYPE_CODE": type_code, "TYPE_LIBELLE": TYPES.get(type_code, ""),
            "NST_2_CODE": nst, "NST_2_LIBELLE": NSTS.get(nst, ""), "MOIS": mois,
            "RID_CODE": rid, "RID_LIBELLE": RIDS.get(rid, ""),
            "TONNES": str(tonnes), "TKM": str(tkm), "TRAINSKM": str(trainskm),
        })

    for i, y in enumerate(years):
        annual = {}
        for tc in TYPES:
            b = _base(tc, i)
            annual[tc] = {k: v * sum(WEIGHTS) for k, v in b.items()}
            for m, w in zip(range(1, 13), WEIGHTS):
                add(y, b["tonnes"] * w, b["tkm"] * w, b["trainskm"] * w, type_code=tc, mois=f"{y}-{m:02d}")
            a = annual[tc]
            add(y, a["tonnes"], a["tkm"], a["trainskm"], type_code=tc)
            for nst, share in NST_SHARE.items():
                add(y, a["tonnes"] * share // 3, a["tkm"] * share // 3, type_code=tc, nst=nst)
        total = {k: sum(annual[tc][k] for tc in TYPES) for k in ("tonnes", "tkm", "trainskm")}
        add(y, total["tonnes"], total["tkm"], total["trainskm"])
        for nst, share in NST_SHARE.items():
            add(y, total["tonnes"] * share // 3, total["tkm"] * share // 3, nst=nst)
        for rid in RIDS:
            add(y, 10, 400, rid=rid)
    return pd.DataFrame(rows, columns=EXPECTED_COLUMNS)


def set_cells(df: pd.DataFrame, value: str, columns: list[str], **where) -> pd.DataFrame:
    """Remplace `columns` par `value` sur les lignes qui correspondent à `where` (ex. ANNEE="2015")."""
    df = df.copy()
    mask = pd.Series(True, index=df.index)
    for col, v in where.items():
        mask &= df[col] == v
    assert mask.any(), f"aucune ligne pour {where}"
    df.loc[mask, columns] = value
    return df


def to_bronze(raw: pd.DataFrame) -> pd.DataFrame:
    """Équivalent en mémoire d'une partition bronze (sans passer par le disque)."""
    b = raw.copy()
    b.insert(0, "_row_number", range(1, len(b) + 1))
    b["_source_file"] = "test.csv"
    b["_source_sha256"] = hashlib.sha256(raw.to_csv(index=False).encode()).hexdigest()
    b["_ingested_at"] = pd.Timestamp("2026-01-01", tz="UTC")
    return b


def write_csv(df: pd.DataFrame, path: Path) -> Path:
    df.to_csv(path, sep=";", index=False)
    return path


@pytest.fixture
def real_sources(isolated_dirs) -> Path:
    """Copie des six CSV réels dans le dossier data/raw/ isolé du test ; retourne ce dossier."""
    raw_dir = isolated_dirs / "data" / "raw"
    for files in REAL_FILES.values():
        shutil.copy(files[-1], raw_dir / files[-1].name)
    return raw_dir


@pytest.fixture
def raw() -> pd.DataFrame:
    return make_raw()


@pytest.fixture
def csv_file(raw, isolated_dirs) -> Path:
    return write_csv(raw, isolated_dirs / "data" / "raw" / "test.csv")
