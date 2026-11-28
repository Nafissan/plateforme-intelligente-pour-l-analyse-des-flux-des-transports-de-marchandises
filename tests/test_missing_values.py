"""Règles de traitement des valeurs manquantes."""
from __future__ import annotations

import pandas as pd
import pytest

from conftest import set_cells, to_bronze
from rail_pipeline.missing_values import (CONF_CODE, MAX_BACKTEST_WAPE, _round_preserving_sum,
                                          handle_missing_values)
from rail_pipeline.silver_transform import transform


def run(raw):
    facts, dims = transform(to_bronze(raw))
    return handle_missing_values(facts, dims)


def treatment(report, method, measure=None):
    return next(t for t in report.treatments if t.method == method and (measure is None or t.measure == measure))


# --- arrondi -------------------------------------------------------------------------------------

@pytest.mark.parametrize("values,total", [([1.4, 1.3, 1.3], 4), ([0.5, 0.5], 1), ([3.0, 2.0], 5), ([10 / 3] * 3, 10)])
def test_arrondi_conserve_la_somme(values, total):
    out = _round_preserving_sum(pd.Series(values), total)
    assert out.sum() == total
    assert ((out - pd.Series(values)).abs() < 1).all()


def test_arrondi_deterministe():
    s = pd.Series([1 / 3] * 6)
    assert _round_preserving_sum(s, 2).tolist() == _round_preserving_sum(s, 2).tolist()


# --- zéros déduits --------------------------------------------------------------------------------

def test_tonnes_nd_avec_tkm_nul_deduites_a_zero(raw):
    raw = set_cells(raw, "0", ["TKM"], ANNEE="2014", NST_2_CODE="01", TYPE_CODE="")
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", NST_2_CODE="01", TYPE_CODE="")
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", NST_2_CODE="02", TYPE_CODE="")  # tkm > 0 : reste NULL
    facts, _, report = run(raw)
    nst = facts["annuel_par_marchandise"].set_index(["annee", "nst_2_code"])

    assert nst.loc[(2014, "01"), "tonnes_complete"] == 0
    assert nst.loc[(2014, "01"), "tonnes_qualite"] == "deduite"
    assert pd.isna(nst.loc[(2014, "02"), "tonnes_complete"])
    assert nst.loc[(2014, "02"), "tonnes_qualite"] == "non_disponible"
    assert treatment(report, "zero_si_tkm_nul").rows_filled == 1


# --- répartition mensuelle ----------------------------------------------------------------------------

def test_mois_estimes_somment_exactement_a_l_annuel(raw):
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="1", NST_2_CODE="", RID_CODE="")
    raw = raw.copy()
    # l'annuel 2014 du type 1 reste publié : on remet sa valeur
    annual_mask = (raw["ANNEE"] == "2014") & (raw["TYPE_CODE"] == "1") & (raw["MOIS"] == "") & (raw["NST_2_CODE"] == "")
    raw.loc[annual_mask, "TONNES"] = "7801"  # base 7 800 + 1 : non multiple de 78, teste l'arrondi
    facts, _, report = run(raw)
    m = facts["mensuel_par_type"]
    m = m[(m["annee"] == 2014) & (m["type_code"] == "1")]

    assert (m["tonnes_qualite"] == "estimee").all()
    assert m["tonnes"].isna().all()  # la valeur publiée n'est jamais remplie
    assert m["tonnes_complete"].sum() == 7801
    assert treatment(report, "repartition_prorata_tkm", "tonnes").applied


def test_repartition_refusee_si_backtest_au_dessus_du_seuil(raw):
    # 2015 publié mais très éloigné du prorata des tkm : la méthode doit être jugée non fiable
    raw = raw.copy()
    rows = (raw["ANNEE"] == "2015") & (raw["MOIS"] != "")
    raw.loc[rows, "TONNES"] = [str(1000 if i % 2 else 1) for i in range(rows.sum())]
    for tc in ("1", "2"):  # l'annuel reste égal à la somme des mois (contrôle d'additivité)
        mask = (raw["ANNEE"] == "2015") & (raw["TYPE_CODE"] == tc)
        monthly_sum = raw.loc[mask & (raw["MOIS"] != ""), "TONNES"].astype(int).sum()
        raw.loc[mask & (raw["MOIS"] == "") & (raw["NST_2_CODE"] == ""), "TONNES"] = str(monthly_sum)
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="1", NST_2_CODE="", RID_CODE="")
    annual_2014 = (raw["ANNEE"] == "2014") & (raw["TYPE_CODE"] == "1") & (raw["MOIS"] == "") & (raw["NST_2_CODE"] == "")
    raw.loc[annual_2014, "TONNES"] = "7800"
    facts, dims = transform(to_bronze(raw))
    facts, _, report = handle_missing_values(facts, dims)

    t = treatment(report, "repartition_prorata_tkm", "tonnes")
    assert not t.applied and t.backtest_wape > MAX_BACKTEST_WAPE
    m = facts["mensuel_par_type"]
    assert m.loc[(m["annee"] == 2014) & (m["type_code"] == "1"), "tonnes_complete"].isna().all()


def test_pas_de_repartition_sans_annuel(raw):
    raw = set_cells(raw, "nd", ["TRAINSKM"], ANNEE="2014", TYPE_CODE="1", NST_2_CODE="")  # mois ET annuel
    facts, _, _ = run(raw)
    m = facts["mensuel_par_type"]
    sel = m[(m["annee"] == 2014) & (m["type_code"] == "1")]
    assert sel["trainskm_complete"].isna().all()
    assert (sel["trainskm_qualite"] == "non_disponible").all()


# --- agrégat confidentiel ---------------------------------------------------------------------------

def test_agregat_confidentiel_exact_et_valeurs_individuelles_preservees(raw):
    raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="2", NST_2_CODE="01")
    facts, dims, report = run(raw)
    cross = facts["annuel_type_marchandise"]
    conf = cross[(cross["nst_2_code"] == CONF_CODE)]
    secret = cross[cross["tonnes_qualite"] == "confidentielle"]
    annual = facts["annuel_par_type"].set_index(["annee", "type_code"])

    assert len(conf) == 1 and conf.iloc[0]["tonnes_qualite"] == "agregat_confidentiel"
    published = cross[(cross["annee"] == 2015) & (cross["type_code"] == "2") & (cross["tonnes_qualite"] == "observee")]
    assert conf.iloc[0]["tonnes_complete"] == annual.loc[(2015, "2"), "tonnes_complete"] - published["tonnes_complete"].sum()
    assert secret["tonnes_complete"].isna().all()  # jamais déduit individuellement
    assert CONF_CODE in dims["dim_marchandise_nst"]["nst_2_code"].tolist()


def test_agregat_quand_toutes_les_cellules_sont_confidentielles(raw):
    for nst in ("01", "02"):  # aucune cellule publiée pour ce type-année
        raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="2", NST_2_CODE=nst)
    facts, _, _ = run(raw)
    conf = facts["annuel_type_marchandise"].query("nst_2_code == @CONF_CODE")
    annual = facts["annuel_par_type"].set_index(["annee", "type_code"]).loc[(2015, "2")]
    assert conf["tonnes_complete"].iloc[0] == annual["tonnes_complete"]  # agrégat = annuel entier
    assert conf["tkm_complete"].iloc[0] == annual["tkm_complete"]


def test_agregat_incoherent_ignore(raw):
    raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="2", NST_2_CODE="01")
    raw = set_cells(raw, "99999999", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="2", NST_2_CODE="02")  # > annuel
    facts, _, report = run(raw)
    assert not (facts["annuel_type_marchandise"]["nst_2_code"] == CONF_CODE).any()
    assert "incohérent" in treatment(report, "agregat_confidentiel").note


# --- propriété générale ---------------------------------------------------------------------------------

def test_les_valeurs_publiees_ne_sont_jamais_modifiees(raw):
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="2", NST_2_CODE="", RID_CODE="")
    raw = set_cells(raw, "secret", ["TONNES", "TKM"], ANNEE="2015", TYPE_CODE="1", NST_2_CODE="02")
    before, dims = transform(to_bronze(raw))
    after, _, _ = handle_missing_values(before, dims)
    for name, df in before.items():
        a = after[name][after[name]["_source_row"].notna()].reset_index(drop=True)
        for m in ("tonnes", "tkm", "trainskm"):
            if m in df.columns:
                assert a[m].equals(df[m].reset_index(drop=True)), f"{name}.{m} modifié"
                obs = a[a[f"{m}_qualite"] == "observee"]
                assert (obs[m] == obs[f"{m}_complete"]).all()
