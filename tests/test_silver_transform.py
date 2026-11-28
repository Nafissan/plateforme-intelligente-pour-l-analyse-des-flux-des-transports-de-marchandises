"""Règles de transformation : typage, validation, découpage par niveau, dimensions."""
from __future__ import annotations

import pandas as pd
import pytest

from conftest import set_cells, to_bronze
from rail_pipeline.silver_transform import SourceError, _clean_label, _parse_measure, transform


# --- mesures -------------------------------------------------------------------------------

def test_mesure_entiers_et_sentinelles():
    value, quality = _parse_measure(pd.Series(["12", " 7 ", "nd", "secret", ""]), "TONNES")
    assert value.tolist()[:2] == [12, 7] and value.isna().tolist()[2:] == [True, True, True]
    assert quality.tolist() == ["observee", "observee", "non_disponible", "confidentielle", "non_publiee"]


@pytest.mark.parametrize("bad", ["-5", "1,5", "1.5", "12a", "ND", "n/a"])
def test_mesure_refuse_les_valeurs_invalides(bad):
    with pytest.raises(SourceError, match="non numériques"):
        _parse_measure(pd.Series(["10", bad]), "TONNES")


# --- validations ligne à ligne ----------------------------------------------------------------

def test_refuse_un_mois_incoherent_avec_l_annee(raw):
    raw = set_cells(raw, "2015-01", ["MOIS"], ANNEE="2014", TYPE_CODE="1", MOIS="2014-01")
    with pytest.raises(SourceError, match="MOIS et ANNEE incohérents"):
        transform(to_bronze(raw))


@pytest.mark.parametrize("mois", ["2014-13", "2014-1", "201401"])
def test_refuse_un_format_de_mois_invalide(raw, mois):
    raw = set_cells(raw, mois, ["MOIS"], ANNEE="2014", TYPE_CODE="1", MOIS="2014-01")
    with pytest.raises(SourceError, match="AAAA-MM"):
        transform(to_bronze(raw))


def test_refuse_une_annee_invalide(raw):
    raw = set_cells(raw, "14", ["ANNEE"], ANNEE="2014", RID_CODE="8")
    with pytest.raises(SourceError, match="ANNEE"):
        transform(to_bronze(raw))


def test_refuse_une_combinaison_de_dimensions_inconnue(raw):
    raw = set_cells(raw, "2014-01", ["MOIS"], ANNEE="2014", NST_2_CODE="01", TYPE_CODE="")  # NST + mois
    with pytest.raises(SourceError, match="Combinaisons de dimensions inattendues"):
        transform(to_bronze(raw))


def test_refuse_une_cle_en_double(raw):
    raw = pd.concat([raw, raw[raw["RID_CODE"] == "8"].head(1)], ignore_index=True)
    with pytest.raises(SourceError, match="Clés en double dans annuel_matieres_dangereuses"):
        transform(to_bronze(raw))


def test_refuse_un_code_avec_deux_libelles(raw):
    raw = set_cells(raw, "8_Autre libellé", ["RID_LIBELLE"], ANNEE="2015", RID_CODE="8")
    with pytest.raises(SourceError, match="plusieurs libellés"):
        transform(to_bronze(raw))


# --- libellés et dimensions ---------------------------------------------------------------------

def test_libelle_nettoye():
    assert _clean_label("01", "01_Agriculture - chasse - pêche") == "Agriculture, chasse, pêche"
    with pytest.raises(SourceError, match="ne commence pas par son code"):
        _clean_label("02", "01_Agriculture")


def test_dimensions_triees_numeriquement(raw):
    _, dims = transform(to_bronze(raw))
    assert dims["dim_rid"]["rid_code"].tolist() == ["5.1", "8"]
    assert dims["dim_type_trafic"]["type_libelle"].tolist() == ["National", "International Entrant"]


# --- découpage -----------------------------------------------------------------------------------

def test_six_tables_sans_perte_de_ligne(raw):
    facts, _ = transform(to_bronze(raw))
    assert len(facts) == 6
    assert sum(len(t) for t in facts.values()) == len(raw)
    assert len(facts["mensuel_par_type"]) == 2 * 2 * 12  # 2 années x 2 types x 12 mois


def test_mesure_jamais_publiee_retiree_du_niveau(raw):
    facts, _ = transform(to_bronze(raw))
    assert "trainskm" in facts["annuel_par_type"].columns
    assert "trainskm" not in facts["annuel_par_marchandise"].columns  # toujours vide à ce niveau
    assert "trainskm" not in facts["annuel_matieres_dangereuses"].columns


def test_mesure_partiellement_publiee_conservee(raw):
    raw = set_cells(raw, "", ["TRAINSKM"], ANNEE="2014", TYPE_CODE="1")  # vide sur certains mois seulement
    facts, _ = transform(to_bronze(raw))
    monthly = facts["mensuel_par_type"]
    assert "trainskm" in monthly.columns
    assert (monthly["trainskm_qualite"] == "non_publiee").sum() == 12


def test_types_et_tracabilite(raw):
    facts, _ = transform(to_bronze(raw))
    m = facts["mensuel_par_type"]
    assert str(m["tonnes"].dtype) == "Int64" and str(m["annee"].dtype) == "Int64"
    assert m["periode"].min() == pd.Timestamp("2014-01-01")
    assert m["_source_row"].notna().all()
