"""Construction de la couche silver : bronze (6 sources) -> transformation -> valeurs manquantes -> contrôles.

Ordre de traitement :
  1. rail_annuel : transformation (silver_transform) puis valeurs manquantes (missing_values) ;
     ses totaux nationaux servent ensuite aux fichiers régionaux ;
  2. rail_origine + rail_destination + rail_flux_region (silver_regional) ;
  3. rail_technique (silver_technique) ; 4. tkm_modes (silver_modes) ;
  5. contrôles d'additivité (fichier annuel), contrôles inter-fichiers (quality_cross) ;
  6. contrôle de volume (volume.py), comparé au profil de la dernière exécution réussie ;
  7. écriture, seulement si tout est passé.

Sortie dans data/silver/ (ou out_dir) :
    <table>.parquet           16 tables de faits et 3 dimensions issues des sources
    _quality_report.json      contrôles, traitements des valeurs manquantes, décompte par qualité
Les fichiers .parquet d'une exécution précédente qui ne font plus partie du résultat sont supprimés.

Indicateurs qualité : mesurés sur les valeurs publiées (étape silver_transform, lignes d'agrégat
confidentiel exclues) puis sur les valeurs complétées (étape silver_valeurs_manquantes).

La couche silver est déterministe : pour les mêmes sources et le même code, les fichiers ont le même
contenu d'une exécution à l'autre (aucune date d'exécution n'y est écrite).
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

import pandas as pd

from rail_pipeline import bronze, dq_metrics, volume
from rail_pipeline.missing_values import handle_missing_values, measures_of
from rail_pipeline.quality import build_report
from rail_pipeline.quality_cross import cross_checks
from rail_pipeline.run_context import LOGGER_NAME, file_sha256
from rail_pipeline.schema import TABLE_KEYS
from rail_pipeline.silver_modes import transform_modes
from rail_pipeline.silver_regional import transform_regional
from rail_pipeline.silver_technique import transform_technique
from rail_pipeline.silver_transform import transform
from rail_pipeline.sources import SOURCES
from rail_pipeline.storage import silver_dir, write_parquet_tables

REPORT_NAME = "_quality_report.json"
log = logging.getLogger(LOGGER_NAME)


def _treatment(t: dict) -> dict:
    """Format commun des traitements (fichier annuel : Treatment ; autres : dict simple)."""
    if "method" in t:
        return t
    return {"table": t["table"], "measure": t.get("measure", "toutes"), "method": t["methode"],
            "rows_filled": t["lignes"], "applied": True, "backtest_wape": None, "note": t.get("note", "")}


def read_sources(bronze_paths: dict[str, Path | str] | None = None) -> dict[str, pd.DataFrame]:
    """Lit la partition bronze de chaque source (la dernière ingérée si aucun chemin n'est donné)."""
    paths = bronze_paths or {}
    raw = {}
    for sid in SOURCES:
        df = bronze.read_bronze(paths.get(sid), source_id=sid)
        if df["_source_sha256"].nunique() != 1:
            raise ValueError(f"La partition bronze de {sid} doit provenir d'un seul fichier source")
        raw[sid] = df
    return raw


def _published_only(tables: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Retire les lignes créées par le pipeline (agrégats confidentiels) : état « valeurs publiées »."""
    out = {}
    for name, df in tables.items():
        ms = measures_of(df)
        out[name] = df[~df[[f"{m}_qualite" for m in ms]].eq("agregat_confidentiel").all(axis=1)] if ms else df
    return out


def build_silver(bronze_paths: dict[str, Path | str] | None = None, out_dir: Path | None = None,
                 previous_volume: dict | None = None) -> dict:
    raw = read_sources(bronze_paths)
    shas = {sid: df["_source_sha256"].iloc[0] for sid, df in raw.items()}

    facts, dims = transform(raw["rail_annuel"])
    before_annual = dq_metrics.profile_tables(facts, "silver_transform", completed=False)
    facts, dims, mv_report = handle_missing_values(facts, dims)
    treatments = mv_report.to_dict()

    regional, tr = transform_regional(raw["rail_origine"], raw["rail_destination"], raw["rail_flux_region"], facts)
    treatments += [_treatment(t) for t in tr]
    technique, tr = transform_technique(raw["rail_technique"])
    treatments += [_treatment(t) for t in tr]
    modes, tr = transform_modes(raw["tkm_modes"])
    treatments += [_treatment(t) for t in tr]

    tables = {**facts, **regional, **technique, **modes}
    log.info("Transformation : %d tables de faits, %d dimensions", len(tables), len(dims))
    for t in treatments:
        log.info("Valeurs manquantes %s.%s — %s : %d%s%s", t["table"], t["measure"], t["method"], t["rows_filled"],
                 "" if t["applied"] else " (NON appliqué)",
                 f", backtest {t['backtest_wape']:.1%}" if t.get("backtest_wape") is not None else "")

    others = {k: v for k, v in tables.items() if k not in facts}
    before = pd.concat([before_annual, dq_metrics.profile_tables(_published_only(others), "silver_transform",
                                                                 completed=False)], ignore_index=True)

    cross = cross_checks(tables)
    vol, vol_profile = volume.volume_checks(tables, TABLE_KEYS, previous_volume)  # lève VolumeError
    report = build_report(tables, treatments, shas, cross, vol)                    # lève QualityError
    after = pd.concat([dq_metrics.profile_tables({**tables, **dims}, "silver_valeurs_manquantes", completed=True),
                       dq_metrics.coherence_and_accuracy(report)], ignore_index=True)

    checks = report["controles_additivite"] + cross
    log.info("Contrôles de cohérence : %d/%d OK, %d non évalués", sum(c["statut"] == "ok" for c in checks),
             len(checks), sum(c["statut"] == "non_evalue" for c in checks))
    for c in checks:
        if c["statut"] == "non_evalue":
            log.warning("Contrôle non évalué : %s (%s)", c["controle"], c["mesure"])
    log.info("Contrôle de volume : %d contrôles, %d alertes", len(vol), sum(c["statut"] == "alerte" for c in vol))
    for c in vol:
        if c["statut"] in ("alerte", "info"):
            log.log(logging.WARNING if c["statut"] == "alerte" else logging.INFO,
                    "Volume %s — %s : %s", c["table"], c["controle"], c["detail"])

    out_dir = Path(out_dir) if out_dir else silver_dir()
    out = {**tables, **dims}
    paths = write_parquet_tables(out, out_dir)
    for stale in set(out_dir.glob("*.parquet")) - set(paths.values()):
        stale.unlink()
        log.info("Fichier silver obsolète supprimé : %s", stale.name)
    report_path = out_dir / REPORT_NAME
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True, default=str),
                           encoding="utf-8")

    hashes = {p.name: file_sha256(p) for p in [*paths.values(), report_path]}
    return {"paths": {k: str(v) for k, v in paths.items()},
            "rows": {k: int(len(v)) for k, v in out.items()},
            "hashes": dict(sorted(hashes.items())),
            "sources": shas,
            "report": report,
            "volume_profile": vol_profile,
            "metrics": pd.concat([before, after], ignore_index=True)}


def silver_tables(directory: Path | None = None) -> dict[str, Path]:
    return {p.stem: p for p in sorted((directory or silver_dir()).glob("*.parquet"))}
