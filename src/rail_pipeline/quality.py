"""Couche silver, étape 3 : contrôles qualité et rapport.

Les tables se recoupent (le total = somme des types = somme des marchandises ; l'annuel = somme
des 12 mois). Ces égalités servent de contrôles : elles détectent une erreur dans la source ou dans
le traitement des valeurs manquantes. Un écart au-delà de la tolérance arrête le pipeline.

Le rapport ne contient aucune date d'exécution : pour une même source, il est identique d'une
exécution à l'autre (la date d'ingestion est dans le journal bronze).
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline.silver_transform import MEASURES

# écart relatif toléré entre une somme et le total publié (arrondis de la source : max observé 0,09 %)
TOLERANCE = 0.005


class QualityError(ValueError):
    """Un contrôle de cohérence a échoué."""


def _compare(detail: pd.DataFrame, parts: str, total: str, label: str, measure: str) -> dict:
    d = detail.dropna(subset=[parts, total])
    d = d[d[total].astype(float) > 0]
    rel = (d[parts].astype(float) - d[total].astype(float)).abs() / d[total].astype(float)
    # un contrôle sans aucun groupe à comparer ne prouve rien : "non_evalue", jamais "ok"
    statut = "non_evalue" if d.empty else ("ok" if rel.max() <= TOLERANCE else "echec")
    return {"controle": label, "mesure": measure, "groupes_compares": int(len(d)),
            "ecart_relatif_max": round(float(rel.max()), 6) if len(d) else None,
            "statut": statut, "ok": statut == "ok"}


def additivity_checks(t: dict[str, pd.DataFrame]) -> list[dict]:
    checks = []
    total = t["total_annuel"].set_index("annee")
    by_type = t["annuel_par_type"]
    monthly = t["mensuel_par_type"]
    by_nst = t["annuel_par_marchandise"]
    cross = t["annuel_type_marchandise"]

    n_types = by_type["type_code"].nunique()
    for m in MEASURES:
        c = f"{m}_complete"
        # types -> total (seulement les années où tous les types sont connus)
        s = by_type.groupby("annee")[c].agg(["sum", "count"])
        s = s[s["count"] == n_types]
        checks.append(_compare(s.join(total[[c]]), "sum", c, "somme des types = total annuel", m))

        # 12 mois -> annuel par type
        s = monthly.groupby(["annee", "type_code"])[c].agg(["sum", "count"])
        s = s[s["count"] == 12]
        ann = by_type.set_index(["annee", "type_code"])[[c]]
        checks.append(_compare(s.join(ann), "sum", c, "somme des 12 mois = annuel par type", m))

        if c in by_nst.columns:
            n_nst = by_nst["nst_2_code"].nunique()
            s = by_nst.groupby("annee")[c].agg(["sum", "count"])
            s = s[s["count"] == n_nst]
            checks.append(_compare(s.join(total[[c]]), "sum", c, "somme des marchandises = total annuel", m))

        if c in cross.columns:
            # un groupe est comparable si ses seules cellules nulles sont confidentielles ET couvertes
            # par une ligne d'agrégat confidentiel (sinon la somme serait incomplète)
            g = cross.groupby(["annee", "type_code"])
            uncovered_null = g.apply(lambda x: (x[c].isna() & (x[f"{m}_qualite"] != "confidentielle")).any())
            has_secret = g.apply(lambda x: (x[f"{m}_qualite"] == "confidentielle").any())
            has_aggregate = g.apply(lambda x: (x[f"{m}_qualite"] == "agregat_confidentiel").any())
            comparable = ~uncovered_null & (~has_secret | has_aggregate)
            s = g[c].sum().to_frame("sum")[comparable]
            checks.append(_compare(s.join(ann), "sum", c,
                                   "somme des marchandises (agrégat confidentiel inclus) = annuel par type", m))
    return checks


def quality_counts(t: dict[str, pd.DataFrame]) -> dict:
    from rail_pipeline.missing_values import measures_of

    out = {}
    for name, df in sorted(t.items()):
        out[name] = {"lignes": int(len(df))}
        for m in measures_of(df):
            out[name][m] = {k: int(v) for k, v in df[f"{m}_qualite"].value_counts().sort_index().items()}
    return out


def build_report(t: dict[str, pd.DataFrame], treatments: list[dict], sources: dict[str, str],
                 cross: list[dict] | None = None, volume: list[dict] | None = None) -> dict:
    """sources : {source_id: sha256}. cross : contrôles inter-fichiers ; volume : contrôles de volume.

    Lève QualityError si un contrôle d'additivité ou inter-fichiers est en échec.
    """
    checks = additivity_checks(t)
    report = {
        "sources": dict(sorted(sources.items())),
        "tolerance_additivite": TOLERANCE,
        "controles_additivite": checks,
        "controles_inter_fichiers": cross or [],
        "controles_volume": volume or [],
        "traitements_valeurs_manquantes": treatments,
        "qualite_par_table": quality_counts(t),
    }
    failed = [c for c in checks + (cross or []) if c["statut"] == "echec"]
    if failed:
        raise QualityError(f"Contrôles de cohérence en échec : {failed}")
    return report
