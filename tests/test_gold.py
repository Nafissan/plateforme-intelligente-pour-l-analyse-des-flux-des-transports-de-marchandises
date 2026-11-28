"""Couche gold : modèle en étoile (sans base), puis chargement, contraintes, agrégats et contrôles
de cohérence sur une vraie base PostgreSQL (TEST_DATABASE_URL ; ignorés sinon).

Les tests avec base utilisent le jeu synthétique de conftest.py, pas le vrai CSV.
"""
from __future__ import annotations

import os

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from conftest import set_cells, to_bronze, write_csv
from rail_pipeline import bronze, gold, gold_model
from rail_pipeline.gold_checks import GoldConsistencyError
from rail_pipeline.gold_model import ALL_ID, NIVEAUX, build_model
from rail_pipeline.missing_values import handle_missing_values
from rail_pipeline.silver import build_silver, silver_tables
from rail_pipeline.silver_transform import SourceError, transform


def model_of(raw):
    facts, dims = transform(to_bronze(raw))
    facts, dims, _ = handle_missing_values(facts, dims)
    log = pd.DataFrame([{"ingested_at": "2026-01-01T00:00:00+00:00", "source_file": "test.csv",
                         "source_sha256": facts["total_annuel"]["_source_sha256"].iloc[0], "rows": len(raw),
                         "status": "ingere", "bronze_path": "x"}])
    return build_model({n: facts[n] for n in NIVEAUX}, {k: v for k, v in dims.items()}, log), facts


# --- modèle, sans base ----------------------------------------------------------------------------

def test_une_ligne_de_fait_par_valeur_silver_et_grain_unique(raw):
    model, facts = model_of(raw)
    f = model["fait_transport"]
    assert len(f) == sum(len(df) for df in facts.values())
    assert f.groupby("niveau_agregation").size().to_dict() == {n: len(df) for n, df in facts.items()}
    assert not f.duplicated(["temps_id", "flux_id", "marchandise_id", "rid_id", "mode_id"]).any()
    assert f["fait_id"].tolist() == list(range(1, len(f) + 1))


def test_niveaux_agreges_pointent_vers_le_membre_tous(raw):
    f = model_of(raw)[0]["fait_transport"]
    total = f[f["niveau_agregation"] == "total_annuel"]
    assert (total[["flux_id", "marchandise_id", "rid_id"]] == ALL_ID).all().all()
    assert (total["temps_id"] % 100 == 0).all()
    monthly = f[f["niveau_agregation"] == "mensuel_par_type"]
    assert (monthly["flux_id"] != ALL_ID).all() and (monthly["temps_id"] % 100 != 0).all()


def test_flux_origine_destination(raw):
    flux = model_of(raw)[0]["dim_flux"].set_index("flux_code")
    assert flux.loc["TOUS", "est_membre_tous"] and flux.loc["TOUS", "flux_id"] == 0
    assert (flux.loc["1", "origine"], flux.loc["1", "destination"]) == ("Territoire national", "Territoire national")
    assert (flux.loc["2", "origine"], flux.loc["2", "destination"], flux.loc["2", "sens"]) == \
        ("Étranger", "Territoire national", "Importation")


def test_flux_au_sens_inconnu_refuse(raw):
    raw = set_cells(raw, "1_Cabotage", ["TYPE_LIBELLE"], TYPE_CODE="1")  # le code 1 ne veut plus dire « national »
    with pytest.raises(SourceError, match="sens origine/destination inconnu"):
        model_of(raw)


def test_mesure_sans_objet_a_un_niveau(raw):
    f = model_of(raw)[0]["fait_transport"]
    nst = f[f["niveau_agregation"] == "annuel_par_marchandise"]
    assert (nst["trainskm_qualite"] == "sans_objet").all() and nst["trainskm"].isna().all()


def test_valeur_publiee_et_complete_distinguees(raw):
    raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="2", NST_2_CODE="01")
    model, _ = model_of(raw)
    f, nst = model["fait_transport"], model["dim_marchandise"]
    conf_id = int(nst.loc[nst["nst_code"] == "CONF", "marchandise_id"].iloc[0])
    conf = f[f["marchandise_id"] == conf_id]
    assert len(conf) == 1 and conf["tkm"].notna().all() and conf["tkm_publie"].isna().all()
    assert conf["source_ligne"].isna().all()  # ligne calculée : pas de ligne source
    obs = f[f["tkm_qualite"] == "observee"]
    assert (obs["tkm"] == obs["tkm_publie"]).all()


def test_calendrier(raw):
    t = model_of(raw)[0]["dim_temps"].set_index("temps_id")
    assert t.loc[201400, "granularite"] == "annee" and pd.isna(t.loc[201400, "mois"])
    assert t.loc[201402, "nb_jours"] == 28 and t.loc[201402, "trimestre"] == 1
    assert t.loc[201412, "libelle"] == "décembre 2014" and t.loc[201407, "semestre"] == 2


def test_modele_deterministe(raw):
    a, _ = model_of(raw)
    b, _ = model_of(raw)
    for name in a:
        pd.testing.assert_frame_equal(a[name], b[name])


# --- avec PostgreSQL --------------------------------------------------------------------------------

needs_db = pytest.mark.skipif(not os.environ.get("TEST_DATABASE_URL"), reason="TEST_DATABASE_URL non défini")


@pytest.fixture
def engine():
    return create_engine(os.environ["TEST_DATABASE_URL"])


@pytest.fixture
def silver_paths(csv_file):
    build_silver(bronze.ingest_raw_file(csv_file).bronze_path)
    return silver_tables()


def q(engine, sql):
    with engine.connect() as c:
        return c.execute(text(sql)).fetchall()


@pytest.mark.integration
@needs_db
def test_chargement_et_controles_ok(engine, silver_paths):
    result = gold.load_gold(silver_paths, engine)
    assert all(c["statut"] == "ok" for c in result["checks"]), [c for c in result["checks"] if c["statut"] != "ok"]
    assert result["rows"]["fait_transport"] == sum(len(pd.read_parquet(silver_paths[n])) for n in NIVEAUX)
    assert {t for t in result["rows"] if t.startswith("agg_")} == set(gold.agg_views())


@pytest.mark.integration
@needs_db
def test_contraintes_postgres(engine, silver_paths):
    gold.load_gold(silver_paths, engine)
    cases = {
        "doublon de grain": "INSERT INTO gold.fait_transport SELECT fait_id + 100000, niveau_agregation, temps_id, flux_id, "
                            "marchandise_id, rid_id, mode_id, source_id, tonnes, tonnes_publie, tonnes_qualite, tkm, tkm_publie, "
                            "tkm_qualite, trainskm, trainskm_publie, trainskm_qualite, source_ligne FROM gold.fait_transport LIMIT 1",
        "niveau incohérent": "UPDATE gold.fait_transport SET flux_id = 1 WHERE niveau_agregation = 'total_annuel'",
        "valeur publiée modifiée": "UPDATE gold.fait_transport SET tkm = tkm + 1 WHERE tkm_qualite = 'observee'",
        "absence non justifiée": "UPDATE gold.fait_transport SET tkm = NULL, tkm_publie = NULL WHERE tkm_qualite = 'observee'",
        "code sans dimension": "UPDATE gold.fait_transport SET marchandise_id = 999 WHERE niveau_agregation = 'annuel_par_marchandise'",
        "valeur négative": "UPDATE gold.fait_transport SET tkm = -1, tkm_publie = -1",
    }
    for label, sql in cases.items():
        with pytest.raises(Exception) as err:
            with engine.begin() as c:
                c.execute(text(sql))
        assert "violates" in str(err.value), label


@pytest.mark.integration
@needs_db
def test_controle_detecte_une_incoherence_invisible_aux_contraintes(engine, silver_paths, monkeypatch):
    """Une valeur faussée de façon cohérente (utilisée = publiée) passe toutes les contraintes du DDL :
    seuls les contrôles gold/silver peuvent la voir. Le gold précédent doit rester intact."""
    gold.load_gold(silver_paths, engine)
    before = q(engine, "SELECT SUM(tkm) FROM gold.fait_transport")[0][0]

    original = gold_model.build_fact

    def corrupted(facts, dims):
        f = original(facts, dims)
        row = f.index[(f["niveau_agregation"] == "annuel_par_type") & (f["tkm_qualite"] == "observee")][0]
        f.loc[row, ["tkm", "tkm_publie"]] += 1000
        return f

    monkeypatch.setattr(gold_model, "build_fact", corrupted)
    with pytest.raises(GoldConsistencyError, match="sommes des valeurs"):
        gold.load_gold(silver_paths, engine)
    assert q(engine, "SELECT SUM(tkm) FROM gold.fait_transport")[0][0] == before  # rollback complet


@pytest.mark.integration
@needs_db
def test_agregats(engine, silver_paths):
    gold.load_gold(silver_paths, engine)
    # parts des flux et des marchandises : 100 %
    assert all(abs(float(s) - 100) < 0.05 for (s,) in q(engine,
               "SELECT SUM(part_tkm_pct) FROM gold.agg_origine_destination GROUP BY annee"))
    # trimestres : 4 par an, somme = année
    rows = q(engine, "SELECT q.annee, SUM(q.tkm), a.tkm FROM gold.agg_periode_trimestrielle q "
                     "JOIN gold.agg_periode_annuelle a USING (annee) GROUP BY q.annee, a.tkm")
    assert len(rows) == 2 and all(s == t for _, s, t in rows)  # jeu synthétique : additivité exacte
    # échanges : solde = export - import
    for imp, exp, solde in q(engine, "SELECT import_tkm, export_tkm, solde_tkm FROM gold.agg_echanges_internationaux"):
        assert solde == (exp or 0) - (imp or 0) or imp is None or exp is None
    # mode : 100 % ferroviaire
    assert {float(p) for (p,) in q(engine, "SELECT part_modale_tkm_pct FROM gold.agg_mode")} == {100.0}


@pytest.mark.integration
@needs_db
def test_somme_mensuelle_nulle_si_un_flux_manque(engine, csv_file, raw):
    write_csv(set_cells(raw, "nd", ["TKM"], ANNEE="2014", TYPE_CODE="2", MOIS="2014-03"), csv_file)
    build_silver(bronze.ingest_raw_file(csv_file, force=True).bronze_path)
    gold.load_gold(silver_tables(), engine)
    rows = dict(q(engine, "SELECT mois, tkm FROM gold.agg_periode_mensuelle WHERE annee = 2014"))
    assert rows[3] is None and rows[4] is not None  # pas de somme partielle trompeuse
