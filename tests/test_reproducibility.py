"""Reproductibilité et journalisation : déterminisme du silver, manifeste, journal, reprise d'exécution.

Ces tests utilisent les six CSV réels de data/raw/ (copiés dans un dossier temporaire) : le silver
croise les fichiers et a besoin de toutes les sources.
"""
from __future__ import annotations

import json

import pandas as pd
import pytest

from conftest import needs_sources
from rail_pipeline import bronze, pipeline
from rail_pipeline.run_context import RunContext, code_fingerprint, sanitize_run_id
from rail_pipeline.silver import build_silver
from rail_pipeline.sources import SOURCES
from rail_pipeline.storage import log_dir

N_SILVER_FILES = 16 + 3 + 1  # tables de faits + dimensions + rapport qualité


@needs_sources
def test_silver_identique_octet_par_octet(real_sources, tmp_path):
    paths = {sid: bronze.ingest_raw_file(next(real_sources.glob(s.motif)), sid).bronze_path for sid, s in SOURCES.items()}
    first = build_silver(paths, out_dir=tmp_path / "a")["hashes"]
    second = build_silver(paths, out_dir=tmp_path / "b")["hashes"]
    assert first == second and len(first) == N_SILVER_FILES


def test_empreinte_du_code_stable():
    assert code_fingerprint() == code_fingerprint()
    assert len(code_fingerprint()) == 64


def test_empreinte_inclut_le_projet_dbt():
    from rail_pipeline.run_context import _code_files

    names = [n for n, _ in _code_files()]
    assert any(n.startswith("dbt/models/") for n in names) and any(n.startswith("dbt/seeds/") for n in names)


def test_run_id_airflow_utilisable_comme_nom_de_fichier():
    assert sanitize_run_id("manual__2026-11-14T04:29:00+00:00") == "manual__2026-11-14T04_29_00_00_00"


@needs_sources
def test_manifeste_complet(real_sources):
    ctx = RunContext()
    paths = pipeline.stage_bronze(ctx)
    pipeline.stage_silver(ctx, paths)
    ctx.finish("succes")
    m = json.loads(ctx.manifest_path.read_text(encoding="utf-8"))

    assert m["status"] == "succes" and m["finished_at"]
    assert m["code_sha256"] == code_fingerprint()
    assert m["environment"]["packages"]["pandas"] == pd.__version__
    assert set(m["sources"]) == set(SOURCES)
    annual = next(real_sources.glob(SOURCES["rail_annuel"].motif))
    assert m["sources"]["rail_annuel"]["sha256"] == bronze.sha256_of(annual)
    assert [s["name"] for s in m["stages"]] == ["bronze", "silver"]
    assert all(s["status"] == "succes" and s["duration_s"] is not None for s in m["stages"])
    assert len(m["outputs"]["silver"]) == N_SILVER_FILES
    assert set(m["volume_profile"]) >= {"total_annuel", "flux_od", "mode_region"}
    assert {"max_backtest_wape", "tolerance_additivite"} <= set(m["parameters"])


@needs_sources
def test_journal_horodate_avec_run_id(real_sources):
    ctx = RunContext()
    pipeline.stage_bronze(ctx)
    ctx.finish("succes")
    text = (log_dir() / f"{ctx.run_id}.log").read_text(encoding="utf-8")
    assert f"[{ctx.run_id}] Étape bronze : début" in text
    assert "Étape bronze : terminée" in text and "Bronze tkm_modes" in text


def test_echec_d_etape_journalise_et_inscrit_au_manifeste(isolated_dirs):
    ctx = RunContext()
    with pytest.raises(FileNotFoundError):
        pipeline.stage_bronze(ctx, isolated_dirs / "absent")
    ctx.finish("echec", "fichier absent")
    m = json.loads(ctx.manifest_path.read_text(encoding="utf-8"))
    assert m["status"] == "echec" and m["stages"][0]["status"] == "echec"
    assert "FileNotFoundError" in m["stages"][0]["error"]
    assert "ERROR" in (log_dir() / f"{ctx.run_id}.log").read_text(encoding="utf-8")


@needs_sources
def test_reprise_par_run_id_comme_sous_airflow(real_sources):
    """Chaque tâche Airflow est un processus séparé : elles partagent manifeste et journal par le run_id."""
    first = RunContext("manual__2026-11-14T04:29:00+00:00")
    paths = pipeline.stage_bronze(first)
    second = RunContext("manual__2026-11-14T04:29:00+00:00")  # « autre tâche »
    pipeline.stage_silver(second, paths)
    assert [s["name"] for s in second.manifest["stages"]] == ["bronze", "silver"]
    assert set(second.metrics()["stage"]) == {"source", "bronze", "silver_transform", "silver_valeurs_manquantes"}


@needs_sources
def test_etape_rejouee_remplace_ses_indicateurs(real_sources):
    ctx = RunContext()
    pipeline.stage_bronze(ctx)
    n = len(ctx.metrics())
    pipeline.stage_bronze(ctx)  # nouvelle tentative
    assert len(ctx.metrics()) == n
    assert [s["name"] for s in ctx.manifest["stages"]] == ["bronze"]


@needs_sources
def test_controle_de_volume_compare_a_l_execution_precedente(real_sources):
    first = RunContext()
    pipeline.stage_silver(first, pipeline.stage_bronze(first))
    first.finish("succes")
    second = RunContext()
    pipeline.stage_silver(second, pipeline.stage_bronze(second))
    vol = json.loads((second.dir.parents[1] / "silver" / "_quality_report.json").read_text(encoding="utf-8"))
    checks = {(c["table"], c["controle"]): c["statut"] for c in vol["controles_volume"]}
    assert checks[("flux_od", "lignes_non_diminuees")] == "ok"
    assert second.manifest["previous_volume_profile"] == first.manifest["volume_profile"]
