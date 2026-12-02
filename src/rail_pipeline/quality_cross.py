"""Couche silver : contrôles de cohérence entre fichiers (après traitement des valeurs manquantes).

Les six sources se recoupent. Chaque égalité ci-dessous est vérifiée sur les valeurs complétées
(<m>_complete, lignes d'agrégat confidentiel comprises) et seulement sur les groupes entièrement
connus : un groupe contenant une cellule encore inconnue est écarté (il ne prouve rien).

    region_total (+ CONF)                 = total_annuel                 par année et sens
    region_type                           = region_total                 par année, sens, zone (depuis 2019)
    region_groupe_nst (+ CONF)            = region_total                 par année, sens, zone
    region_nst (+ CONF)                   = region_total                 par année, sens, zone
    region_nst regroupé en 4 groupes      = region_groupe_nst            (vérifie la table NST -> groupe)
    flux_od (+ CONF)                      = annuel_par_type              par année et type
    flux_od sommé par zone d'origine      = region_total (origine)       par année et zone
    flux_od sommé par zone de destination = region_total (destination)   par année et zone
    region_flux 11 + 13 + 30              = region_total (origine)       interne + sortants national et international
    region_flux 11 + 12 + 20              = region_total (destination)   interne + entrants
    region_flux_nst (+ CONF)              = region_flux                  par année, région, type de flux
    technique                             = total_annuel                 par année
    conditionnement 0                     = technique conventionnelle    par année (depuis 2020)
    conditionnements 1 à 4                = technique combinée           par année (depuis 2020)

Le fichier multimodal (mode_region) ne se recoupe avec aucun autre : sa mesure ferroviaire est différente.
Statuts : ok, echec (arrête le pipeline), non_evalue (aucun groupe comparable : signalé, jamais « ok »).
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline.quality import TOLERANCE, _compare
from rail_pipeline.silver_regional import NST_GROUPE

MEASURES = ["tonnes", "tkm"]


def _sum(df: pd.DataFrame, keys: list[str], m: str) -> pd.DataFrame:
    """Somme par groupe, seulement pour les groupes entièrement connus.

    Une cellule secrète est couverte si son groupe a une ligne d'agrégat confidentiel (qui contient
    sa valeur) : elle compte alors pour 0 dans la somme. Toute autre cellule inconnue écarte le groupe.
    """
    c, q = f"{m}_complete", f"{m}_qualite"
    d = df[keys + [c, q]].copy()
    covered = d.groupby(keys, dropna=False)[q].transform(lambda s: (s == "agregat_confidentiel").any())
    d["_unknown"] = d[c].isna() & ~((d[q] == "confidentielle") & covered)
    g = d.groupby(keys, dropna=False).agg(sum=(c, "sum"), unknown=("_unknown", "any"))
    return g.loc[~g["unknown"], ["sum"]]


def _total(df: pd.DataFrame, keys: list[str], m: str) -> pd.DataFrame:
    return df.set_index(keys)[[f"{m}_complete"]].rename(columns={f"{m}_complete": "total"})


def _check(parts: pd.DataFrame, total: pd.DataFrame, label: str, m: str) -> dict:
    return _compare(parts.join(total, how="inner"), "sum", "total", label, m)


def cross_checks(t: dict[str, pd.DataFrame]) -> list[dict]:
    checks = []
    nat = pd.concat([t["total_annuel"].assign(sens=s) for s in ("origine", "destination")])
    rt = t["region_total"]
    rt_zone = rt[rt["zone_code"] != "CONF"]
    zk = ["annee", "sens", "zone_code"]

    for m in MEASURES:
        checks.append(_check(_sum(rt, ["annee", "sens"], m), _total(nat, ["annee", "sens"], m),
                             "régions (agrégat confidentiel inclus) = total national", m))
        checks.append(_check(_sum(t["region_type"], zk, m), _total(rt_zone, zk, m),
                             "types de trafic d'une zone = total de la zone", m))
        for name, label in (("region_groupe_nst", "groupes de marchandises"), ("region_nst", "marchandises NST")):
            checks.append(_check(_sum(t[name], zk, m), _total(rt_zone, zk, m),
                                 f"{label} d'une zone (agrégat confidentiel inclus) = total de la zone", m))

        nst = t["region_nst"][t["region_nst"]["nst_code"] != "CONF"].copy()
        nst["groupe_code"] = nst["nst_code"].map(NST_GROUPE)
        grp = t["region_groupe_nst"][t["region_groupe_nst"]["groupe_code"] != "CONF"]
        checks.append(_check(_sum(nst, zk + ["groupe_code"], m), _total(grp, zk + ["groupe_code"], m),
                             "marchandises NST regroupées = groupes de marchandises", m))

        od = t["flux_od"]
        checks.append(_check(_sum(od, ["annee", "type_code"], m), _total(t["annuel_par_type"], ["annee", "type_code"], m),
                             "matrice des flux (agrégat confidentiel inclus) = total national du type", m))
        od_real = od[(od["zone_orig"] != "CONF") & (od["zone_dest"] != "CONF")]
        for side, col in (("origine", "zone_orig"), ("destination", "zone_dest")):
            # une zone dont une cellule est secrète a une somme inconnue : écartée par _sum
            parts = _sum(od_real.rename(columns={col: "zone_code"}), ["annee", "zone_code"], m)
            tot = _total(rt_zone[rt_zone["sens"] == side], ["annee", "zone_code"], m)
            checks.append(_check(parts, tot, f"matrice des flux sommée par zone de {side} = total de la zone", m))

        rf = t["region_flux"]
        for side, flux in (("origine", ["11", "13", "30"]), ("destination", ["11", "12", "20"])):
            parts = _sum(rf[rf["type_flux_code"].isin(flux)].rename(columns={"region_code": "zone_code"}),
                         ["annee", "zone_code"], m)
            tot = _total(rt_zone[rt_zone["sens"] == side], ["annee", "zone_code"], m)
            checks.append(_check(parts, tot, f"flux {' + '.join(flux)} d'une région = total de la région ({side})", m))

        checks.append(_check(_sum(t["region_flux_nst"], ["annee", "region_code", "type_flux_code"], m),
                             _total(t["region_flux"], ["annee", "region_code", "type_flux_code"], m),
                             "marchandises (agrégat confidentiel inclus) = total région × type de flux", m))

        tech, cond = t["technique"], t["conditionnement"]
        checks.append(_check(_sum(tech, ["annee"], m), _total(t["total_annuel"], ["annee"], m),
                             "techniques d'acheminement = total national", m))
        for groupe, label in (("CONV", "conditionnement 0 = technique conventionnelle"),
                              ("COMBINE", "conditionnements 1 à 4 = technique combinée")):
            checks.append(_check(_sum(cond[cond["technique_groupe"] == groupe], ["annee"], m),
                                 _sum(tech[tech["technique_groupe"] == groupe], ["annee"], m).rename(columns={"sum": "total"}),
                                 label, m))
    return checks
