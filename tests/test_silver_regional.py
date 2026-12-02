"""Fichiers régionaux : zones, zéros structurels, croisement origine/destination, agrégats confidentiels."""
from __future__ import annotations

import pandas as pd
import pytest

from rail_pipeline import geo
from rail_pipeline.missing_values import add_residual_rows
from rail_pipeline.silver_regional import NST, NST_GROUPE, drop_structural_zeros, merge_od, parse_flux_region
from rail_pipeline.silver_transform import SourceError


def od(rows, sha="o"):
    """Matrice minimale : (zone_orig, zone_dest, type, tonnes, qualite)."""
    df = pd.DataFrame(rows, columns=["zone_orig", "zone_dest", "type_code", "tonnes", "tonnes_qualite"])
    df["annee"] = pd.array([2020] * len(df), dtype="Int64")
    df["tonnes"] = df["tonnes"].astype("Int64")
    df["tkm"], df["tkm_qualite"] = df["tonnes"] * 100, df["tonnes_qualite"]
    for m in ("tonnes", "tkm"):
        df[f"{m}_complete"] = df[m]
    df["_source_row"] = pd.array(range(1, len(df) + 1), dtype="Int64")
    df["_source_sha256"] = sha
    return df


def test_zones_harmonisees():
    codes = pd.Series(["11", "99", "BEX", "XXX"])
    assert geo.rail_zone(codes, pd.Series(["FR", "FR", "BE", "XX"])).tolist() == ["11", "FR99", "BE", "XX"]
    assert geo.modes_zone(pd.Series(["94", "99", "AT", "ZZ"])).tolist() == ["94", "NP", "AT", "ZZ"]
    with pytest.raises(SourceError, match="inconnus"):
        geo.rail_zone(pd.Series(["NLX"]))
    with pytest.raises(SourceError, match="Pays incohérent"):
        geo.rail_zone(pd.Series(["BEX"]), pd.Series(["DE"]))


def test_zeros_structurels_retires_et_comptes():
    m = od([("11", "24", "1", 5, "observee"), ("11", "BE", "1", 0, "observee"), ("BE", "11", "2", 7, "observee")])
    kept, removed = drop_structural_zeros(m, "test")
    assert removed == 1 and len(kept) == 2  # un trajet « national » vers la Belgique : impossible, à 0


def test_valeur_non_nulle_sur_combinaison_impossible_arrete():
    with pytest.raises(SourceError, match="combinaisons impossibles"):
        drop_structural_zeros(od([("11", "BE", "1", 3, "observee")]), "test")
    with pytest.raises(SourceError):  # un secret sur une combinaison impossible n'est pas un zéro sûr
        drop_structural_zeros(od([("11", "BE", "1", None, "confidentielle")]), "test")


def test_secret_d_un_cote_recupere_de_l_autre():
    o = od([("11", "24", "1", None, "confidentielle"), ("11", "93", "1", 4, "observee")])
    d = od([("11", "24", "1", 9, "observee"), ("11", "93", "1", 4, "observee")], sha="d")
    merged, n = merge_od(o, d)
    row = merged[merged["zone_dest"] == "24"].iloc[0]
    assert n == 1
    assert row["tonnes_complete"] == 9 and pd.isna(row["tonnes"])  # valeur publiée de ce fichier : intacte
    assert row["tonnes_qualite"] == "recuperee" and row["_source_sha256_dest"] == "d"


def test_valeurs_publiees_differentes_entre_fichiers_arretent():
    with pytest.raises(SourceError, match="Valeurs différentes"):
        merge_od(od([("11", "24", "1", 5, "observee")]), od([("11", "24", "1", 6, "observee")]))


def test_matrices_differentes_entre_fichiers_arretent():
    with pytest.raises(SourceError, match="présente\\(s\\) dans un seul fichier"):
        merge_od(od([("11", "24", "1", 5, "observee")]), od([("11", "93", "1", 5, "observee")]))


def test_agregat_confidentiel_egal_a_la_somme_exacte_des_secrets():
    cells = pd.DataFrame({"annee": [2020] * 3, "nst_code": ["01", "02", "03"],
                          "tonnes": pd.array([60, None, None], dtype="Int64"),
                          "tonnes_qualite": ["observee", "confidentielle", "confidentielle"]})
    cells["tonnes_complete"] = cells["tonnes"]
    totals = pd.DataFrame({"annee": [2020], "tonnes_total": [100]})
    out, added, skipped = add_residual_rows(cells, ["annee"], totals, "nst_code")
    conf = out[out["nst_code"] == "CONF"].iloc[0]
    assert (added, skipped) == (1, 0)
    assert conf["tonnes_complete"] == 40 and conf["tonnes_qualite"] == "agregat_confidentiel"
    assert out.loc[out["nst_code"] == "02", "tonnes_complete"].isna().all()  # secret jamais deviné


def test_agregat_non_cree_sans_total_connu_ou_si_negatif():
    cells = pd.DataFrame({"annee": [2020, 2021, 2022], "nst_code": ["01"] * 3,
                          "tonnes": pd.array([None, None, 80], dtype="Int64"),
                          "tonnes_qualite": ["confidentielle", "confidentielle", "observee"]})
    cells.loc[2, "tonnes_qualite"] = "observee"
    cells = pd.concat([cells, pd.DataFrame({"annee": [2022], "nst_code": ["02"], "tonnes": pd.array([None], dtype="Int64"),
                                            "tonnes_qualite": ["confidentielle"]})], ignore_index=True)
    cells["tonnes_complete"] = cells["tonnes"]
    # 2020 : pas de total -> ignoré ; 2021 : 50 - 0 = 50 -> créé ; 2022 : 70 - 80 < 0 -> ignoré
    totals = pd.DataFrame({"annee": [2021, 2022], "tonnes_total": [50, 70]})
    out, added, skipped = add_residual_rows(cells, ["annee"], totals, "nst_code")
    assert (added, skipped) == (1, 2)
    assert out.loc[out["nst_code"] == "CONF", "tonnes_complete"].tolist() == [50]


def test_table_nst_vers_groupe_complete():
    assert set(NST_GROUPE) == NST and set(NST_GROUPE.values()) == {"1", "2", "3", "4"}


def test_fichier_par_type_de_flux_refuse_un_libelle_inattendu():
    raw = pd.DataFrame({"ANNEE": ["2020"], "REG_CODE": ["11"], "REG_LIBELLE": ["Île-de-France"],
                        "TYPE_FLUX_CODE": ["11"], "TYPE_FLUX_LIBELLE": ["Export"], "NST_2_CODE": [""],
                        "NST_2_LIBELLE": [""], "TONNES": ["5"], "TKM": ["50"], "_row_number": [1], "_source_sha256": ["x"]})
    with pytest.raises(SourceError, match="Libellés de type de flux"):
        parse_flux_region(raw)
    raw["TYPE_FLUX_LIBELLE"] = "Interne"
    out = parse_flux_region(raw)
    assert len(out["region_flux"]) == 1 and out["region_flux_nst"].empty
