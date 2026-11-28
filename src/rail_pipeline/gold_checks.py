"""Contrôles de cohérence du gold avec le silver, exécutés dans la transaction de chargement.

Si un contrôle échoue, gold.py lève GoldConsistencyError : la transaction est annulée et le gold
précédent reste en place, intact. Un gold incohérent n'est donc jamais visible.

Les contrôles comparent ce qui est en base (lu par SQL) à ce que dit le silver (calculé en Python),
indépendamment du code de chargement :

1. Faits, par niveau d'agrégation : nombre de lignes, sommes des valeurs à utiliser et des valeurs
   publiées, nombre de valeurs par qualité. Tout est entier : l'égalité doit être exacte.
2. Dimensions : chaque code du silver est présent, avec le même libellé, plus le membre « Tous ».
3. Agrégats : chaque agrégat est réconcilié avec le silver (même valeur pour chaque année, flux,
   marchandise...), les parts somment à 100 %, les trimestres somment aux mois, le mensuel
   somme à l'annuel (à la tolérance des arrondis de la source près).

Les contraintes du DDL (clés, CHECK) complètent ces contrôles : elles sont vérifiées par PostgreSQL
ligne par ligne pendant le chargement.
"""
from __future__ import annotations

import pandas as pd
from sqlalchemy import text

from rail_pipeline.gold_model import FLUX, NIVEAUX, QUALITES
from rail_pipeline.quality import TOLERANCE
from rail_pipeline.silver_transform import MEASURES

GOLD = "gold"


class GoldConsistencyError(ValueError):
    """Le gold chargé ne correspond pas au silver."""


def _check(label: str, groups: int, max_gap, ok: bool, detail: str = "") -> dict:
    statut = "non_evalue" if groups == 0 else ("ok" if ok else "echec")
    return {"controle": label, "groupes_compares": int(groups),
            "ecart_max": None if max_gap is None or pd.isna(max_gap) else float(max_gap),
            "statut": statut, "detail": detail}


def _read(conn, sql: str) -> pd.DataFrame:
    result = conn.execute(text(sql))
    return pd.DataFrame(result.fetchall(), columns=list(result.keys()))


def _compare(label: str, expected: pd.DataFrame, actual: pd.DataFrame, keys: list[str],
             cols: list[str], rel_tol: float = 0.0) -> dict:
    """Compare deux tables clé par clé ; NULL = NULL est une égalité. Écart relatif pour rel_tol > 0."""
    exp = expected[keys + cols].copy()
    act = actual[keys + cols].copy()
    for df in (exp, act):
        for k in keys:
            df[k] = df[k].astype(str)
    merged = exp.merge(act, on=keys, how="outer", suffixes=("_s", "_g"), indicator=True)
    missing = int((merged["_merge"] != "both").sum())
    worst, bad = 0.0, []
    for c in cols:
        s = pd.to_numeric(merged[f"{c}_s"], errors="coerce").astype(float)
        g = pd.to_numeric(merged[f"{c}_g"], errors="coerce").astype(float)
        null_mismatch = s.isna() != g.isna()
        both = s.notna() & g.notna()
        gap = ((s - g).abs() / s.abs().where(s != 0, 1)).where(both, 0.0)
        worst = max(worst, float(gap.max()) if len(gap) else 0.0)
        n_bad = int(null_mismatch.sum() + (gap > rel_tol).sum())
        if n_bad:
            bad.append(f"{c} : {n_bad}")
    detail = "; ".join(([f"{missing} clé(s) d'un seul côté"] if missing else []) + bad)
    return _check(label, len(merged), worst, not missing and not bad, detail)


# --- 1. faits --------------------------------------------------------------------------------------

def _silver_profile(facts: dict[str, pd.DataFrame]) -> tuple[pd.DataFrame, pd.DataFrame]:
    sums, quals = [], []
    for niveau in NIVEAUX:
        df = facts[niveau]
        row = {"niveau_agregation": niveau, "nb_lignes": len(df)}
        for m in MEASURES:
            present = m in df.columns
            row[f"{m}_somme"] = int(df[f"{m}_complete"].sum()) if present and df[f"{m}_complete"].notna().any() else None
            row[f"{m}_publie_somme"] = int(df[m].sum()) if present and df[m].notna().any() else None
            counts = df[f"{m}_qualite"].value_counts() if present else pd.Series({"sans_objet": len(df)})
            for q in QUALITES:
                quals.append({"niveau_agregation": niveau, "mesure": m, "qualite": q, "n": int(counts.get(q, 0))})
        sums.append(row)
    return pd.DataFrame(sums), pd.DataFrame(quals)


def check_facts(conn, facts: dict[str, pd.DataFrame]) -> list[dict]:
    exp_sums, exp_quals = _silver_profile(facts)
    sum_cols = [f"{m}{s}" for m in MEASURES for s in ("_somme", "_publie_somme")]
    select = ", ".join(f"SUM({m}) AS {m}_somme, SUM({m}_publie) AS {m}_publie_somme" for m in MEASURES)
    act_sums = _read(conn, f"SELECT niveau_agregation, COUNT(*) AS nb_lignes, {select} "
                           f"FROM {GOLD}.fait_transport GROUP BY niveau_agregation")
    unions = " UNION ALL ".join(
        f"SELECT niveau_agregation, '{m}' AS mesure, {m}_qualite AS qualite, COUNT(*) AS n "
        f"FROM {GOLD}.fait_transport GROUP BY niveau_agregation, {m}_qualite" for m in MEASURES)
    act_quals = _read(conn, unions)
    # qualités absentes en base = 0 (le silver liste toutes les qualités, même à 0)
    act_quals = exp_quals[["niveau_agregation", "mesure", "qualite"]].merge(
        act_quals, how="left", on=["niveau_agregation", "mesure", "qualite"]).fillna({"n": 0})
    return [
        _compare("faits : nombre de lignes par niveau = silver", exp_sums, act_sums,
                 ["niveau_agregation"], ["nb_lignes"]),
        _compare("faits : sommes des valeurs (utilisées et publiées) par niveau = silver", exp_sums, act_sums,
                 ["niveau_agregation"], sum_cols),
        _compare("faits : nombre de valeurs par qualité = silver", exp_quals, act_quals,
                 ["niveau_agregation", "mesure", "qualite"], ["n"]),
    ]


# --- 2. dimensions -------------------------------------------------------------------------------------

def check_dimensions(conn, silver_dims: dict[str, pd.DataFrame]) -> list[dict]:
    specs = [  # dimension gold, code gold, libellé gold, dimension silver, code silver, libellé silver
        ("dim_flux", "flux_code", "flux_libelle", "dim_type_trafic", "type_code", "type_libelle"),
        ("dim_marchandise", "nst_code", "nst_libelle", "dim_marchandise_nst", "nst_2_code", "nst_2_libelle"),
        ("dim_matiere_dangereuse", "rid_code", "rid_libelle", "dim_rid", "rid_code", "rid_libelle"),
    ]
    checks = []
    for gdim, gcode, glabel, sdim, scode, slabel in specs:
        expected = silver_dims[sdim].rename(columns={scode: "code", slabel: "libelle"})
        actual = _read(conn, f"SELECT {gcode} AS code, {glabel} AS libelle, est_membre_tous FROM {GOLD}.{gdim}")
        n_all = int(actual["est_membre_tous"].sum())
        actual = actual[~actual["est_membre_tous"]]
        merged = expected.merge(actual, on="code", how="outer", suffixes=("_s", "_g"), indicator=True)
        missing = int((merged["_merge"] != "both").sum())
        wrong = int((merged["libelle_s"] != merged["libelle_g"]).sum()) - missing
        detail = "; ".join(x for x in [f"{missing} code(s) d'un seul côté" if missing else "",
                                       f"{wrong} libellé(s) différent(s)" if wrong else "",
                                       f"{n_all} membre(s) « Tous » au lieu de 1" if n_all != 1 else ""] if x)
        checks.append(_check(f"dimensions : {gdim} = {sdim} + membre « Tous »", len(merged), None, not detail, detail))
    return checks


# --- 3. agrégats -----------------------------------------------------------------------------------------

def _silver_by(df: pd.DataFrame, keys: dict[str, str], measures: list[str]) -> pd.DataFrame:
    """Table silver renommée vers les noms du gold : {colonne silver: colonne gold}, valeurs complétées."""
    out = df[list(keys) + [f"{m}_complete" for m in measures]].rename(
        columns={**keys, **{f"{m}_complete": m for m in measures}})
    return out


def check_aggregates(conn, facts: dict[str, pd.DataFrame]) -> list[dict]:
    checks = []
    tot = facts["total_annuel"]
    typ = facts["annuel_par_type"]

    checks.append(_compare("agrégat période annuelle = silver total_annuel",
                           _silver_by(tot, {"annee": "annee"}, MEASURES),
                           _read(conn, f"SELECT annee, tonnes, tkm, trainskm FROM {GOLD}.agg_periode_annuelle"),
                           ["annee"], MEASURES))
    checks.append(_compare("agrégat mode (ferroviaire) = silver total_annuel",
                           _silver_by(tot, {"annee": "annee"}, ["tonnes", "tkm"]),
                           _read(conn, f"SELECT annee, tonnes, tkm FROM {GOLD}.agg_mode WHERE mode_code = 'FER'"),
                           ["annee"], ["tonnes", "tkm"]))
    checks.append(_compare("agrégat origine/destination = silver annuel_par_type",
                           _silver_by(typ, {"annee": "annee", "type_code": "flux_code"}, MEASURES),
                           _read(conn, f"SELECT annee, flux_code, tonnes, tkm, trainskm FROM {GOLD}.agg_origine_destination"),
                           ["annee", "flux_code"], MEASURES))
    checks.append(_compare("agrégat origine/destination mensuel = silver mensuel_par_type",
                           _silver_by(facts["mensuel_par_type"], {"annee": "annee", "mois": "mois", "type_code": "flux_code"}, MEASURES),
                           _read(conn, f"SELECT annee, mois, flux_code, tonnes, tkm, trainskm FROM {GOLD}.agg_origine_destination_mensuelle"),
                           ["annee", "mois", "flux_code"], MEASURES))
    checks.append(_compare("agrégat marchandise = silver annuel_par_marchandise",
                           _silver_by(facts["annuel_par_marchandise"], {"annee": "annee", "nst_2_code": "nst_code"}, ["tonnes", "tkm"]),
                           _read(conn, f"SELECT annee, nst_code, tonnes, tkm FROM {GOLD}.agg_marchandise"),
                           ["annee", "nst_code"], ["tonnes", "tkm"]))
    checks.append(_compare("agrégat marchandise × origine/destination = silver annuel_type_marchandise",
                           _silver_by(facts["annuel_type_marchandise"], {"annee": "annee", "type_code": "flux_code", "nst_2_code": "nst_code"}, ["tonnes", "tkm"]),
                           _read(conn, f"SELECT annee, flux_code, nst_code, tonnes, tkm FROM {GOLD}.agg_marchandise_origine_destination"),
                           ["annee", "flux_code", "nst_code"], ["tonnes", "tkm"]))
    checks.append(_compare("agrégat matières dangereuses = silver annuel_matieres_dangereuses",
                           _silver_by(facts["annuel_matieres_dangereuses"], {"annee": "annee", "rid_code": "rid_code"}, ["tonnes", "tkm"]),
                           _read(conn, f"SELECT annee, rid_code, tonnes, tkm FROM {GOLD}.agg_matieres_dangereuses"),
                           ["annee", "rid_code"], ["tonnes", "tkm"]))

    # échanges internationaux : le pivot reprend exactement les flux, selon leur sens (pas leur code)
    pivot_cols = {"Importation": "import_tkm", "Exportation": "export_tkm", "Transit": "transit_tkm"}
    sens = typ["type_code"].map({code: s["sens"] for code, s in FLUX.items()})
    exp = (typ.assign(col=sens.map(pivot_cols)).dropna(subset=["col"])
              .pivot_table(index="annee", columns="col", values="tkm_complete", aggfunc="sum"))
    exp = exp.reindex(columns=list(pivot_cols.values())).reindex(sorted(typ["annee"].unique())).reset_index()
    checks.append(_compare("agrégat échanges internationaux = flux entrant, sortant, transit du silver",
                           exp, _read(conn, f"SELECT annee, import_tkm, export_tkm, transit_tkm FROM {GOLD}.agg_echanges_internationaux"),
                           ["annee"], ["import_tkm", "export_tkm", "transit_tkm"]))

    # parts : chaque flux somme à 100 % (agrégat confidentiel inclus)
    parts = _read(conn, f"SELECT annee, flux_id, SUM(part_tkm_dans_flux_pct) AS total "
                        f"FROM {GOLD}.agg_marchandise_origine_destination GROUP BY annee, flux_id")
    gap = (parts["total"].astype(float) - 100).abs()
    checks.append(_check("parts par marchandise dans chaque flux = 100 %", len(parts),
                         gap.max() if len(parts) else None, bool((gap <= 0.1).all())))
    parts = _read(conn, f"SELECT annee, SUM(part_tkm_pct) AS total FROM {GOLD}.agg_origine_destination "
                        f"WHERE part_tkm_pct IS NOT NULL GROUP BY annee")
    gap = (parts["total"].astype(float) - 100).abs()
    checks.append(_check("parts des flux dans l'année = 100 %", len(parts),
                         gap.max() if len(parts) else None, bool((gap <= 0.1).all())))

    # trimestres = somme des mois, sur les années aux 4 trimestres complets
    q = _read(conn, f"""
        SELECT q.annee, q.tkm AS tkm_trimestres, m.tkm AS tkm_mois
        FROM (SELECT annee, SUM(tkm) AS tkm, COUNT(tkm) AS n FROM {GOLD}.agg_periode_trimestrielle GROUP BY annee) q
        JOIN (SELECT annee, SUM(tkm) AS tkm, COUNT(tkm) AS n FROM {GOLD}.agg_periode_mensuelle GROUP BY annee) m USING (annee)
        WHERE q.n = 4 AND m.n = 12""")
    gap = (q["tkm_trimestres"].astype(float) - q["tkm_mois"].astype(float)).abs()
    checks.append(_check("somme des 4 trimestres = somme des 12 mois (tkm)", len(q),
                         gap.max() if len(q) else None, bool((gap == 0).all())))

    # mensuel national -> annuel : tolérance des arrondis de la source
    for m in MEASURES:
        mm = _read(conn, f"SELECT annee, SUM({m}) AS mois, COUNT({m}) AS n FROM {GOLD}.agg_periode_mensuelle GROUP BY annee")
        mm = mm[mm["n"] == 12].merge(_silver_by(tot, {"annee": "annee"}, [m]).dropna(), on="annee")
        rel = (mm["mois"].astype(float) - mm[m].astype(float)).abs() / mm[m].astype(float)
        checks.append(_check(f"somme des 12 mois nationaux = total annuel ({m}, tolérance {TOLERANCE:.1%})",
                             len(mm), rel.max() if len(mm) else None, bool((rel <= TOLERANCE).all())))
    return checks


def run_checks(conn, facts: dict[str, pd.DataFrame], silver_dims: dict[str, pd.DataFrame]) -> list[dict]:
    return check_facts(conn, facts) + check_dimensions(conn, silver_dims) + check_aggregates(conn, facts)
