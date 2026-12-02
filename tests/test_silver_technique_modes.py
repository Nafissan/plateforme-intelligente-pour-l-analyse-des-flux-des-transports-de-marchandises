"""Fichiers « conventionnel et combiné » et multimodal : niveaux, sans objet, absences non comblées."""
from __future__ import annotations

import pandas as pd
import pytest

from rail_pipeline.silver_modes import transform_modes
from rail_pipeline.silver_technique import transform_technique
from rail_pipeline.silver_transform import SourceError


def technique_raw(rows):
    cols = ["ANNEE", "ACHEM_CODE", "ACHEM_LIBELLE", "COND_CODE", "COND_LIBELLE", "TONNES", "TKM",
            "UTI_CH", "UTI_V", "UTI_CH_EVP", "UTI_V_EVP"]
    df = pd.DataFrame(rows, columns=cols)
    df["_row_number"], df["_source_sha256"] = range(1, len(df) + 1), "x"
    return df


def test_technique_et_conditionnement_separes_uti_sans_objet_pour_le_conventionnel():
    tables, treatments = transform_technique(technique_raw([
        ["2020", "COMBINE", "Combiné", "", "", "10", "100", "2", "1", "3", "1"],
        ["2020", "CONV_TE", "Trains entiers", "", "", "20", "200", "", "", "", ""],
        ["2020", "", "", "0", "Conventionnel", "20", "200", "", "", "", ""],
        ["2020", "", "", "1", "Conteneurs", "10", "100", "2", "1", "3", "1"],
    ]))
    tech, cond = tables["technique"], tables["conditionnement"]
    assert len(tech) == 2 and len(cond) == 2
    conv = tech[tech["technique_code"] == "CONV_TE"].iloc[0]
    assert conv["technique_groupe"] == "CONV" and conv["uti_ch_qualite"] == "sans_objet" and pd.isna(conv["uti_ch_complete"])
    assert cond.set_index("conditionnement_code").loc["1", "technique_groupe"] == "COMBINE"
    assert treatments[0]["lignes"] == 8  # 4 mesures UTI x 2 lignes conventionnelles


def test_uti_renseignee_pour_du_conventionnel_refusee():
    with pytest.raises(SourceError, match="conventionnel"):
        transform_technique(technique_raw([["2020", "CONV", "Conv", "", "", "1", "1", "5", "", "", ""]]))


def test_ligne_sans_niveau_ou_code_inconnu_refuses():
    with pytest.raises(SourceError, match="soit la technique, soit le conditionnement"):
        transform_technique(technique_raw([["2020", "", "", "", "", "1", "1", "", "", "", ""]]))
    with pytest.raises(SourceError, match="inconnus"):
        transform_technique(technique_raw([["2020", "FERROUTAGE", "x", "", "", "1", "1", "1", "1", "1", "1"]]))


def modes_raw(rows):
    df = pd.DataFrame(rows, columns=["date_mesure", "geocode_region", "libelle_region", "mode_transport", "valeur"])
    df["_row_number"], df["_source_sha256"] = range(1, len(df) + 1), "x"
    return df


def test_modes_format_long_valeur_decimale_et_absences_non_comblees():
    tables, _ = transform_modes(modes_raw([
        ["2020-01-01", "11", "Île-de-France", "routier", "1234.5"],
        ["2020-01-01", "99", "Non précisé", "ferroviaire", "10"],
    ]))
    t = tables["mode_region"]
    assert len(t) == 2  # pas de ligne fluviale créée pour l'Île-de-France
    assert t["zone_code"].tolist() == ["11", "NP"] and t["mode_code"].tolist() == ["ROU", "FER"]
    assert t["tkm"].iloc[0] == 1234.5 and (t["tkm_qualite"] == "observee").all()


def test_modes_date_ou_mode_inattendus_refuses():
    with pytest.raises(SourceError, match="1er janvier"):
        transform_modes(modes_raw([["2020-06-01", "11", "IDF", "routier", "1"]]))
    with pytest.raises(SourceError, match="Modes de transport inconnus"):
        transform_modes(modes_raw([["2020-01-01", "11", "IDF", "aérien", "1"]]))
    with pytest.raises(SourceError, match="nombre positif"):
        transform_modes(modes_raw([["2020-01-01", "11", "IDF", "routier", "-3"]]))
