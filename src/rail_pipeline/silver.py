"""Construction de la couche silver : bronze -> transformation -> valeurs manquantes -> contrôles.

Sortie dans data/silver/rail_freight/ (ou out_dir) :
    <table>.parquet           six tables de faits et trois dimensions
    _quality_report.json      contrôles d'additivité, traitements appliqués, décompte par qualité

Les indicateurs qualité sont mesurés après la transformation puis après le traitement des valeurs
manquantes, et retournés dans result["metrics"] (le pipeline les enregistre dans le dossier de l'exécution).

La couche silver est déterministe : pour une même source et un même code, les fichiers ont le même
contenu d'une exécution à l'autre (aucune date d'exécution n'y est écrite).
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

import pandas as pd

from rail_pipeline import bronze, dq_metrics
from rail_pipeline.missing_values import handle_missing_values
from rail_pipeline.quality import build_report
from rail_pipeline.run_context import LOGGER_NAME, file_sha256
from rail_pipeline.silver_transform import transform
from rail_pipeline.storage import silver_dir, write_parquet_tables

REPORT_NAME = "_quality_report.json"
log = logging.getLogger(LOGGER_NAME)


def build_silver(bronze_path: Path | str | None = None, out_dir: Path | None = None) -> dict:
    raw = bronze.read_bronze(bronze_path)
    shas = raw["_source_sha256"].unique()
    if len(shas) != 1:
        raise ValueError("La partition bronze doit provenir d'un seul fichier source")

    facts, dims = transform(raw)
    log.info("Transformation : %d tables de faits, %d dimensions", len(facts), len(dims))
    before = dq_metrics.profile_tables(facts, "silver_transform", completed=False)

    facts, dims, mv_report = handle_missing_values(facts, dims)
    for t in mv_report.treatments:
        log.info("Valeurs manquantes %s.%s — %s : %d valeurs%s%s", t.table, t.measure, t.method, t.rows_filled,
                 "" if t.applied else " (NON appliqué)",
                 f", backtest {t.backtest_wape:.1%}" if t.backtest_wape is not None else "")

    report = build_report(facts, mv_report.to_dict(), shas[0])
    after = pd.concat([dq_metrics.profile_tables(facts, "silver_valeurs_manquantes", completed=True),
                       dq_metrics.coherence_and_accuracy(report)], ignore_index=True)
    checks = report["controles_additivite"]
    log.info("Contrôles d'additivité : %d/%d OK, %d non évalués (aucun groupe comparable)",
             sum(c["statut"] == "ok" for c in checks), len(checks), sum(c["statut"] == "non_evalue" for c in checks))
    for c in checks:
        if c["statut"] == "non_evalue":
            log.warning("Contrôle non évalué : %s (%s)", c["controle"], c["mesure"])

    out_dir = Path(out_dir) if out_dir else silver_dir()
    paths = write_parquet_tables({**facts, **dims}, out_dir)
    report_path = out_dir / REPORT_NAME
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")

    hashes = {p.name: file_sha256(p) for p in [*paths.values(), report_path]}
    return {"paths": {k: str(v) for k, v in paths.items()},
            "rows": {k: int(len(v)) for k, v in {**facts, **dims}.items()},
            "hashes": dict(sorted(hashes.items())),
            "report": report,
            "metrics": pd.concat([before, after], ignore_index=True)}


def silver_tables(directory: Path | None = None) -> dict[str, Path]:
    return {p.stem: p for p in sorted((directory or silver_dir()).glob("*.parquet"))}
