"""Reproductibilité et journalisation : déterminisme du silver, manifeste, journal, reprise d'exécution."""
from __future__ import annotations

import json

import pandas as pd
import pytest

from rail_pipeline import bronze, pipeline
from rail_pipeline.run_context import RunContext, code_fingerprint, sanitize_run_id
from rail_pipeline.silver import build_silver
from rail_pipeline.storage import log_dir


def test_silver_identique_octet_par_octet(csv_file, tmp_path):
    path = bronze.ingest_raw_file(csv_file).bronze_path
    first = build_silver(path, out_dir=tmp_path / "a")["hashes"]
    second = build_silver(path, out_dir=tmp_path / "b")["hashes"]
    assert first == second and len(first) == 10  # 6 faits + 3 dimensions + rapport


def test_empreinte_du_code_stable():
    assert code_fingerprint() == code_fingerprint()
    assert len(code_fingerprint()) == 64


def test_run_id_airflow_utilisable_comme_nom_de_fichier():
    assert sanitize_run_id("manual__2026-11-14T04:29:00+00:00") == "manual__2026-11-14T04_29_00_00_00"


def test_manifeste_complet(csv_file):
    ctx = RunContext()
    path = pipeline.stage_bronze(ctx, csv_file)
    pipeline.stage_silver(ctx, path)
    ctx.finish("succes")
    m = json.loads(ctx.manifest_path.read_text(encoding="utf-8"))

    assert m["status"] == "succes" and m["finished_at"]
    assert m["code_sha256"] == code_fingerprint()
    assert m["environment"]["packages"]["pandas"] == pd.__version__
    assert m["source"]["sha256"] == bronze.sha256_of(csv_file)
    assert [s["name"] for s in m["stages"]] == ["bronze", "silver"]
    assert all(s["status"] == "succes" and s["duration_s"] is not None for s in m["stages"])
    assert len(m["outputs"]["silver"]) == 10
    assert {"max_backtest_wape", "tolerance_additivite"} <= set(m["parameters"])


def test_journal_horodate_avec_run_id(csv_file):
    ctx = RunContext()
    pipeline.stage_bronze(ctx, csv_file)
    ctx.finish("succes")
    text = (log_dir() / f"{ctx.run_id}.log").read_text(encoding="utf-8")
    assert f"[{ctx.run_id}] Étape bronze : début" in text
    assert "Étape bronze : terminée" in text and "succes" in text


def test_echec_d_etape_journalise_et_inscrit_au_manifeste(isolated_dirs):
    ctx = RunContext()
    with pytest.raises(FileNotFoundError):
        pipeline.stage_bronze(ctx, isolated_dirs / "absent.csv")
    ctx.finish("echec", "fichier absent")
    m = json.loads(ctx.manifest_path.read_text(encoding="utf-8"))
    assert m["status"] == "echec" and m["stages"][0]["status"] == "echec"
    assert "FileNotFoundError" in m["stages"][0]["error"]
    assert "ERROR" in (log_dir() / f"{ctx.run_id}.log").read_text(encoding="utf-8")


def test_reprise_par_run_id_comme_sous_airflow(csv_file):
    """Chaque tâche Airflow est un processus séparé : elles partagent manifeste et journal par le run_id."""
    first = RunContext("manual__2026-11-14T04:29:00+00:00")
    path = pipeline.stage_bronze(first, csv_file)
    second = RunContext("manual__2026-11-14T04:29:00+00:00")  # « autre tâche »
    pipeline.stage_silver(second, path)
    assert [s["name"] for s in second.manifest["stages"]] == ["bronze", "silver"]
    assert set(second.metrics()["stage"]) == {"source", "bronze", "silver_transform", "silver_valeurs_manquantes"}


def test_etape_rejouee_remplace_ses_indicateurs(csv_file):
    ctx = RunContext()
    pipeline.stage_bronze(ctx, csv_file)
    n = len(ctx.metrics())
    pipeline.stage_bronze(ctx, csv_file)  # nouvelle tentative
    assert len(ctx.metrics()) == n
    assert [s["name"] for s in ctx.manifest["stages"]] == ["bronze"]
