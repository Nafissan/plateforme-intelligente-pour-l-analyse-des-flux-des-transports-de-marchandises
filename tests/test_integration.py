"""Tests d'intégration : le vrai CSV, et une vraie base PostgreSQL si TEST_DATABASE_URL est défini.

Ils figent les résultats connus sur la source réelle : un changement de code qui les modifie
doit être volontaire. Ignorés automatiquement si le CSV ou la base sont absents.

Base de test (jamais celle de production : le schéma gold y est recréé) :
    TEST_DATABASE_URL=postgresql+psycopg2://rail:<mot de passe>@postgres:5432/rail_data_test
"""
from __future__ import annotations

import os
import shutil

import pytest
from sqlalchemy import create_engine, text

from conftest import REAL_CSV
from rail_pipeline import bronze, pipeline
from rail_pipeline.run_context import RunContext
from rail_pipeline.silver import build_silver

pytestmark = pytest.mark.integration
needs_csv = pytest.mark.skipif(not REAL_CSV.exists(), reason="CSV réel absent de data/raw/")
needs_db = pytest.mark.skipif(not os.environ.get("TEST_DATABASE_URL"), reason="TEST_DATABASE_URL non défini")


@pytest.fixture
def real_bronze(isolated_dirs):
    dest = isolated_dirs / "data" / "raw" / REAL_CSV.name
    shutil.copy(REAL_CSV, dest)
    return dest, bronze.ingest_raw_file(dest).bronze_path


@needs_csv
def test_resultats_connus_sur_la_source_reelle(real_bronze):
    result = build_silver(real_bronze[1])
    assert result["rows"]["mensuel_par_type"] == 1536
    assert result["rows"]["annuel_type_marchandise"] == 840  # 800 + 40 agrégats confidentiels

    filled = {(t["table"], t["measure"], t["method"]): t["rows_filled"]
              for t in result["report"]["traitements_valeurs_manquantes"]}
    assert filled == {
        ("annuel_par_marchandise", "tonnes", "zero_si_tkm_nul"): 13,
        ("mensuel_par_type", "tonnes", "repartition_prorata_tkm"): 960,
        ("mensuel_par_type", "trainskm", "repartition_prorata_tkm"): 240,
        ("annuel_type_marchandise", "tonnes+tkm", "agregat_confidentiel"): 40,
    }
    checks = result["report"]["controles_additivite"]
    assert all(c["statut"] == "ok" for c in checks) and all(c["groupes_compares"] > 0 for c in checks)


@needs_csv
@needs_db
def test_gold_et_meta_dans_postgres(real_bronze):
    engine = create_engine(os.environ["TEST_DATABASE_URL"])
    ctx = RunContext()
    path = pipeline.stage_bronze(ctx, real_bronze[0])
    rows = pipeline.stage_silver(ctx, path)
    pipeline.stage_gold(ctx, engine, rows)
    ctx.finish("succes")
    pipeline.publish(ctx, engine)

    with engine.connect() as c:
        q = lambda sql: c.execute(text(sql)).fetchall()
        assert q("SELECT count(*) FROM gold.fait_transport")[0][0] == 3020
        assert q("SELECT count(*) FROM information_schema.table_constraints WHERE table_schema='gold' "
                 "AND constraint_type='PRIMARY KEY'")[0][0] == 7  # 6 dimensions + 1 table de faits
        kpi = q("SELECT distance_moyenne_km, charge_moyenne_t_par_train FROM gold.agg_periode_annuelle WHERE annee=2025")[0]
        assert float(kpi[0]) == pytest.approx(427.3, abs=0.1) and float(kpi[1]) == pytest.approx(631.9, abs=0.1)
        shares = q("SELECT min(s), max(s) FROM (SELECT sum(part_tkm_dans_flux_pct) s "
                   "FROM gold.agg_marchandise_origine_destination GROUP BY annee, flux_id) x")[0]
        assert float(shares[0]) == pytest.approx(100, abs=0.05) and float(shares[1]) == pytest.approx(100, abs=0.05)
        national_2025 = q("SELECT origine, destination, part_tkm_pct FROM gold.agg_origine_destination "
                          "WHERE annee = 2025 AND flux_code = '1'")[0]
        assert national_2025[:2] == ("Territoire national", "Territoire national")
        assert float(national_2025[2]) == pytest.approx(62.89, abs=0.01)
        assert q("SELECT count(*) FROM gold.agg_periode_trimestrielle")[0][0] == 128  # 32 années x 4
        ok = q(f"SELECT value FROM meta.dq_metrics WHERE run_id='{ctx.run_id}' AND metric='taux_controles_ok'")[0][0]
        assert ok == 1.0
        assert q(f"SELECT status FROM meta.pipeline_runs WHERE run_id='{ctx.run_id}'")[0][0] == "succes"
        stages = {r[0] for r in q(f"SELECT DISTINCT stage FROM meta.dq_metrics WHERE run_id='{ctx.run_id}'")}
        assert stages == {"source", "bronze", "silver_transform", "silver_valeurs_manquantes", "gold"}
