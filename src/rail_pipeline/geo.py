"""Harmonisation des zones géographiques entre sources.

Les sources ne codent pas les lieux de la même façon :
- fichiers ferroviaires du SDES : régions INSEE ("11"... "93"), "99" = France non précisé,
  pays étrangers en codes NUTS suffixés par X ("BEX" = Belgique non précisé), "XXX" = autres pays ;
- fichier multimodal : régions INSEE ("94" Corse comprise), pays en codes ISO à deux lettres ("BE"),
  "99" = non précisé (sans pays), "ZZ" = autre.

Toutes sont ramenées à un code de zone commun (référentiel dbt seeds/ref_zones.csv) :
- région française : code INSEE ;
- pays : code ISO à deux lettres ;
- "FR99" France, région non précisée ; "XX" autres pays étrangers (regroupés par le SDES) ;
- "NP" non précisé et "ZZ" autre (fichier multimodal, sens non documenté par le producteur) ;
- "CONF" zones confidentielles agrégées (calculées par le pipeline, voir missing_values.py).
Un code inconnu arrête le traitement : il faut alors compléter ce module et le référentiel.
"""
from __future__ import annotations

import re

import pandas as pd

from rail_pipeline.silver_transform import SourceError

REGIONS_FR = ["11", "24", "27", "28", "32", "44", "52", "53", "75", "76", "84", "93", "94"]
CONF_ZONE = "CONF"

# code SDES -> (zone harmonisée, pays de la zone)
_RAIL = {**{r: (r, "FR") for r in REGIONS_FR}, "99": ("FR99", "FR"),
         "BEX": ("BE", "BE"), "DEX": ("DE", "DE"), "ESX": ("ES", "ES"), "ITX": ("IT", "IT"),
         "LUX": ("LU", "LU"), "XXX": ("XX", "XX")}


def rail_zone(codes: pd.Series, countries: pd.Series | None = None) -> pd.Series:
    """Codes de région SDES -> zones harmonisées ; vérifie la cohérence avec le code pays si fourni."""
    unknown = sorted(set(codes) - set(_RAIL))
    if unknown:
        raise SourceError(f"Codes de zone SDES inconnus : {unknown[:5]} (compléter geo.py et ref_zones.csv)")
    zones = codes.map(lambda c: _RAIL[c][0])
    if countries is not None:
        expected = codes.map(lambda c: _RAIL[c][1])
        bad = expected != countries
        if bad.any():
            raise SourceError(f"Pays incohérent avec la zone : {list(zip(codes[bad], countries[bad]))[:5]}")
    return zones


def is_france(zones: pd.Series) -> pd.Series:
    return zones.isin(REGIONS_FR + ["FR99"])


def modes_zone(codes: pd.Series) -> pd.Series:
    """Codes du fichier multimodal -> zones harmonisées."""
    def one(c: str) -> str:
        if c in REGIONS_FR:
            return c
        if c == "99":
            return "NP"
        if re.fullmatch(r"[A-Z]{2}", c):
            return c  # pays ISO, ou ZZ
        raise SourceError(f"Code de zone inconnu dans le fichier multimodal : {c!r}")
    return codes.map(one)
