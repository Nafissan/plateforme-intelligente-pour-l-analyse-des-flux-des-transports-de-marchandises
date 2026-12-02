"""Couche silver : fichiers ferroviaires régionaux du SDES (2016-2025).

Sources : rail_origine, rail_destination (deux faces de la même information) et rail_flux_region.

Les fichiers par origine et par destination empilent cinq niveaux, reconnus aux colonnes renseignées :
    total par zone, zone × type de trafic (depuis 2019), zone × groupe de marchandises (4 groupes),
    zone × marchandise NST (20 divisions), zone × type × zone de l'autre côté (matrice des flux).

Tables produites (zones harmonisées, voir geo.py) :
    region_total        annee, sens, zone_code                     (sens = origine | destination)
    region_type         annee, sens, zone_code, type_code
    region_groupe_nst   annee, sens, zone_code, groupe_code
    region_nst          annee, sens, zone_code, nst_code
    flux_od             annee, zone_orig, zone_dest, type_code     (fusion des deux fichiers)
    region_flux         annee, region_code, type_flux_code
    region_flux_nst     annee, region_code, type_flux_code, nst_code

Traitement des valeurs manquantes (mêmes conventions que le fichier annuel : <m>, <m>_complete,
<m>_qualite ; la valeur publiée n'est jamais modifiée) :
1. Zéros structurels : la matrice des flux contient toutes les combinaisons zone × type × zone, y compris
   impossibles (trajet « national » vers l'étranger). Ces lignes doivent valoir 0 ; elles sont retirées
   et comptées. Une valeur non nulle sur une combinaison impossible arrête le traitement.
2. Croisement des fichiers : la matrice figure dans les deux fichiers. Une cellule secrète d'un côté
   mais publiée de l'autre reçoit la valeur publiée (qualité « recuperee »). Deux valeurs publiées
   différentes arrêtent le traitement.
3. Agrégats confidentiels (ligne « CONF ») : somme exacte des cellules secrètes d'un groupe, par
   différence avec un total connu. Valeurs individuelles jamais déduites.
4. Les vrais zéros (aucun trafic) restent des zéros observés.
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline import geo
from rail_pipeline.missing_values import CONF_CODE, add_residual_rows
from rail_pipeline.silver_transform import SourceError, _parse_measure

MEASURES = ["tonnes", "tkm"]
TYPES = {"1", "2", "3", "4"}
GROUPES = {"1", "2", "3", "4"}
NST = {f"{i:02d}" for i in range(1, 21)}
TYPES_FLUX = {"11": "Interne", "12": "National entrant", "13": "National sortant",
              "20": "International entrant", "30": "International sortant"}
# Regroupement des divisions NST en 4 groupes, d'après « Concepts et définitions » du SDES (onglet Variables)
NST_GROUPE = {**{c: "1" for c in ("05", "11", "12", "13", "16", "18", "19")},
              **{c: "2" for c in ("09", "10")}, **{c: "3" for c in ("01", "04")},
              **{c: "4" for c in ("02", "03", "06", "07", "08", "14", "15", "17", "20")}}

KEYS = {
    "region_total": ["annee", "sens", "zone_code"],
    "region_type": ["annee", "sens", "zone_code", "type_code"],
    "region_groupe_nst": ["annee", "sens", "zone_code", "groupe_code"],
    "region_nst": ["annee", "sens", "zone_code", "nst_code"],
    "flux_od": ["annee", "zone_orig", "zone_dest", "type_code"],
    "region_flux": ["annee", "region_code", "type_flux_code"],
    "region_flux_nst": ["annee", "region_code", "type_flux_code", "nst_code"],
}


def _base(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.rename(columns=str.lower).copy()
    text = [c for c in df.columns if not c.startswith("_")]
    df[text] = df[text].apply(lambda s: s.str.strip())
    if not df["annee"].str.fullmatch(r"\d{4}").all():
        raise SourceError("ANNEE contient des valeurs qui ne sont pas des années sur 4 chiffres")
    df["annee"] = df["annee"].astype(int).astype("Int64")
    for m in MEASURES:
        df[m], df[f"{m}_qualite"] = _parse_measure(df[m], m.upper())
        if (df[m] < 0).any():
            raise SourceError(f"Valeurs négatives dans {m.upper()}")
        df[f"{m}_complete"] = df[m]
    df["_source_row"] = df.pop("_row_number").astype("Int64")
    return df


def _check_codes(series: pd.Series, allowed: set, label: str) -> None:
    bad = sorted(set(series.dropna()) - allowed - {""})
    if bad:
        raise SourceError(f"Codes {label} inconnus : {bad[:5]}")


def _cols(keys: list[str]) -> list[str]:
    return keys + [c for m in MEASURES for c in (m, f"{m}_complete", f"{m}_qualite")] + ["_source_row", "_source_sha256"]


def _check_unique(df: pd.DataFrame, name: str) -> None:
    dup = df.duplicated(KEYS[name])
    if dup.any():
        raise SourceError(f"Clés en double dans {name} : {df.loc[dup, KEYS[name]].head(3).to_dict('records')}")


# --- fichiers par origine / destination ------------------------------------------------------

def parse_regional(raw: pd.DataFrame, sens: str) -> dict[str, pd.DataFrame]:
    """Découpe un fichier par origine (sens="origine") ou par destination (sens="destination")."""
    main, other = ("orig", "dest") if sens == "origine" else ("dest", "orig")
    df = _base(raw)
    df["zone_code"] = geo.rail_zone(df[f"reg_{main}_code"], df[f"pays_{main}_code"])
    _check_codes(df["type_code"], TYPES, "de type de trafic")
    _check_codes(df["regr_nst_code"], GROUPES, "de groupe de marchandises")
    _check_codes(df["nst_2_code"], NST, "NST")

    filled = {k: df[c] != "" for k, c in (("type", "type_code"), ("groupe", "regr_nst_code"),
                                          ("nst", "nst_2_code"), ("autre", f"reg_{other}_code"))}
    level = pd.Series(["+".join(k for k, f in filled.items() if f.iloc[i]) for i in range(len(df))], index=df.index)
    allowed = {"", "type", "groupe", "nst", "type+autre"}
    unknown = sorted(set(level) - allowed)
    if unknown:
        raise SourceError(f"Combinaisons de dimensions inattendues dans le fichier par {sens} : {unknown}")

    df["sens"] = sens
    out = {
        "region_total": df[level == ""].assign(),
        "region_type": df[level == "type"],
        "region_groupe_nst": df[level == "groupe"].rename(columns={"regr_nst_code": "groupe_code"}),
        "region_nst": df[level == "nst"].rename(columns={"nst_2_code": "nst_code"}),
    }
    out = {name: t[_cols(KEYS[name])].reset_index(drop=True) for name, t in out.items()}

    od = df[level == "type+autre"].copy()
    od["zone_autre"] = geo.rail_zone(od[f"reg_{other}_code"], od[f"pays_{other}_code"])
    od["zone_orig"], od["zone_dest"] = (od["zone_code"], od["zone_autre"]) if sens == "origine" \
        else (od["zone_autre"], od["zone_code"])
    out["flux_od"] = od[_cols(KEYS["flux_od"])].reset_index(drop=True)
    for name, t in out.items():
        _check_unique(t, name)
    return out


def possible(od: pd.DataFrame) -> pd.Series:
    """Combinaisons compatibles avec le type de trafic (définitions du SDES)."""
    o, d, t = geo.is_france(od["zone_orig"]), geo.is_france(od["zone_dest"]), od["type_code"]
    return ((t == "1") & o & d) | ((t == "2") & ~o & d) | ((t == "3") & o & ~d) | ((t == "4") & ~o & ~d)


def drop_structural_zeros(od: pd.DataFrame, label: str) -> tuple[pd.DataFrame, int]:
    ok = possible(od)
    impossible = od[~ok]
    nonzero = impossible[[f"{m}_qualite" for m in MEASURES]].ne("observee").any(axis=1) | \
        impossible[MEASURES].fillna(1).ne(0).any(axis=1)
    if nonzero.any():
        raise SourceError(f"{label} : {int(nonzero.sum())} valeur(s) non nulle(s) sur des combinaisons impossibles, "
                          f"ex. {impossible.loc[nonzero, KEYS['flux_od']].head(3).to_dict('records')}")
    return od[ok].reset_index(drop=True), int((~ok).sum())


def merge_od(od_o: pd.DataFrame, od_d: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Fusionne les matrices des deux fichiers ; retourne (matrice, nombre de cellules récupérées)."""
    k = KEYS["flux_od"]
    m = od_o.merge(od_d, on=k, how="outer", suffixes=("", "_d"), indicator=True)
    if (m["_merge"] != "both").any():
        raise SourceError(f"Matrices origine et destination différentes : {int((m['_merge'] != 'both').sum())} "
                          "combinaison(s) présente(s) dans un seul fichier")
    recovered = pd.Series(False, index=m.index)
    for x in MEASURES:
        q_o, q_d = m[f"{x}_qualite"], m[f"{x}_qualite_d"]
        both = (q_o == "observee") & (q_d == "observee")
        conflict = both & (m[x] != m[f"{x}_d"])
        if conflict.any():
            raise SourceError(f"Valeurs différentes entre fichiers origine et destination ({x}) : "
                              f"{m.loc[conflict, k].head(3).to_dict('records')}")
        take = (q_o == "confidentielle") & (q_d == "observee")
        m.loc[take, f"{x}_complete"] = m.loc[take, f"{x}_d"]
        m.loc[take, f"{x}_qualite"] = "recuperee"
        recovered |= take
    m["_source_row_dest"] = m["_source_row_d"]
    m["_source_sha256_dest"] = m["_source_sha256_d"]
    return m[_cols(k) + ["_source_row_dest", "_source_sha256_dest"]], int(recovered.sum())


# --- fichier par type de flux --------------------------------------------------------------------

def parse_flux_region(raw: pd.DataFrame) -> dict[str, pd.DataFrame]:
    df = _base(raw)
    df["region_code"] = geo.rail_zone(df["reg_code"])
    if not geo.is_france(df["region_code"]).all():
        raise SourceError("Le fichier par type de flux ne doit contenir que des régions françaises")
    _check_codes(df["type_flux_code"], set(TYPES_FLUX), "de type de flux")
    labels = df[["type_flux_code", "type_flux_libelle"]].drop_duplicates()
    wrong = labels[labels["type_flux_libelle"] != labels["type_flux_code"].map(TYPES_FLUX)]
    if not wrong.empty:
        raise SourceError(f"Libellés de type de flux inattendus : {wrong.values.tolist()}")
    _check_codes(df["nst_2_code"], NST, "NST")
    df = df.rename(columns={"nst_2_code": "nst_code"})
    out = {"region_flux": df[df["nst_code"] == ""][_cols(KEYS["region_flux"])].reset_index(drop=True),
           "region_flux_nst": df[df["nst_code"] != ""][_cols(KEYS["region_flux_nst"])].reset_index(drop=True)}
    for name, t in out.items():
        _check_unique(t, name)
    return out


# --- orchestration ------------------------------------------------------------------------------------

def _totals(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """Totaux d'une table au format attendu par add_residual_rows : keys + <m>_total."""
    return df[keys + [f"{m}_complete" for m in MEASURES]].rename(
        columns={f"{m}_complete": f"{m}_total" for m in MEASURES})


def transform_regional(raw_orig: pd.DataFrame, raw_dest: pd.DataFrame, raw_flux: pd.DataFrame,
                       national: dict[str, pd.DataFrame]) -> tuple[dict[str, pd.DataFrame], list[dict]]:
    """national : tables silver du fichier annuel (total_annuel, annuel_par_type), pour les totaux."""
    o, d = parse_regional(raw_orig, "origine"), parse_regional(raw_dest, "destination")
    treatments = []

    od_o, n_o = drop_structural_zeros(o.pop("flux_od"), "Fichier par origine")
    od_d, n_d = drop_structural_zeros(d.pop("flux_od"), "Fichier par destination")
    treatments.append({"table": "flux_od", "methode": "zeros_structurels_retires", "lignes": n_o + n_d,
                       "note": f"{n_o} (origine) + {n_d} (destination) combinaisons incompatibles avec le type, toutes à 0"})
    od, recovered = merge_od(od_o, od_d)
    treatments.append({"table": "flux_od", "methode": "croisement_origine_destination", "lignes": recovered,
                       "note": "cellules secrètes d'un côté, publiées de l'autre"})

    tables = {name: pd.concat([o[name], d[name]], ignore_index=True) for name in o}
    tables.update(parse_flux_region(raw_flux))
    tables["flux_od"] = od

    # agrégats confidentiels
    nat = national["total_annuel"]
    nat_total = pd.concat([nat.assign(sens=s) for s in ("origine", "destination")])
    rt = tables["region_total"]
    tables["region_total"], n, skip = add_residual_rows(rt, ["annee", "sens"], _totals(nat_total, ["annee", "sens"]),
                                                        "zone_code")
    treatments.append({"table": "region_total", "methode": "agregat_confidentiel", "lignes": n,
                       "note": f"total national - zones publiées ; {skip} groupe(s) ignoré(s)"})

    region_known = tables["region_total"]
    region_known = region_known[(region_known["zone_code"] != CONF_CODE)
                                & region_known[[f"{m}_qualite" for m in MEASURES]].isin(["observee", "recuperee"]).all(axis=1)]
    for name, code_col in (("region_nst", "nst_code"), ("region_groupe_nst", "groupe_code")):
        tables[name], n, skip = add_residual_rows(tables[name], ["annee", "sens", "zone_code"],
                                                  _totals(region_known, ["annee", "sens", "zone_code"]), code_col)
        treatments.append({"table": name, "methode": "agregat_confidentiel", "lignes": n,
                           "note": f"total de la zone - cellules publiées ; {skip} groupe(s) sans total connu ignoré(s)"})

    typ = national["annuel_par_type"]
    tables["flux_od"], n, skip = add_residual_rows(tables["flux_od"], ["annee", "type_code"],
                                                   _totals(typ, ["annee", "type_code"]), "zone_orig",
                                                   fixed={"zone_dest": CONF_CODE})
    treatments.append({"table": "flux_od", "methode": "agregat_confidentiel", "lignes": n,
                       "note": f"total national du type - flux publiés ; {skip} groupe(s) ignoré(s)"})

    rf = tables["region_flux"]
    rf_known = rf[rf[[f"{m}_qualite" for m in MEASURES]].eq("observee").all(axis=1)]
    tables["region_flux_nst"], n, skip = add_residual_rows(
        tables["region_flux_nst"], ["annee", "region_code", "type_flux_code"],
        _totals(rf_known, ["annee", "region_code", "type_flux_code"]), "nst_code")
    treatments.append({"table": "region_flux_nst", "methode": "agregat_confidentiel", "lignes": n,
                       "note": f"total région × flux - cellules publiées ; {skip} groupe(s) sans total connu ignoré(s)"})

    for name, t in tables.items():
        tables[name] = t.sort_values(KEYS[name]).reset_index(drop=True)
        _check_unique(tables[name], name)
    return tables, treatments
