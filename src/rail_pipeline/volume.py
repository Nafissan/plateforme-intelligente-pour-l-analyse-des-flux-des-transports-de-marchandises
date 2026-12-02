"""Contrôle de volume des tables silver, avant leur écriture.

Deux familles de contrôles :

1. Dans l'exécution (chaque table seule)
   - annees_contigues : pas d'année manquante au milieu d'une série ;
   - combinaisons_stables : une combinaison de dimensions (zone, type, marchandise...) présente une
     année ne disparaît pas l'année suivante. Exceptions documentées :
       * mensuel_par_type : la dernière année peut être partielle (mois publiés au fil de l'eau) ;
       * technique : comparée sur technique_groupe (CONV a été scindé en CONV_TE et CONV_WI en 2019) ;
       * lignes d'agrégat confidentiel (CONF) : elles n'existent que les années avec du secret ;
       * mode_region : une ligne absente n'est pas un zéro, seule la contiguïté des années est vérifiée.

2. Par rapport à la dernière exécution réussie (profil de volume enregistré dans son manifeste)
   - table disparue, année disparue, ou moins de lignes pour une année déjà publiée : échec ;
   - total publié d'une année passée révisé de plus de TOLERANCE : alerte (le producteur révise
     parfois ses chiffres ; c'est à signaler, pas à bloquer) ;
   - nouvelles années ou nouvelles lignes : information.

Un échec arrête le pipeline avant toute écriture : la couche silver précédente reste en place.
"""
from __future__ import annotations

import pandas as pd

from rail_pipeline.missing_values import CONF_CODE
from rail_pipeline.quality import TOLERANCE

PARTIAL_LAST_YEAR = {"mensuel_par_type"}
COMBINATION_OVERRIDES = {"technique": ["technique_groupe"]}
NO_COMBINATION_CHECK = {"mode_region"}


class VolumeError(ValueError):
    """Un contrôle de volume bloquant a échoué."""


def _main_measure(df: pd.DataFrame) -> str | None:
    for m in ("tonnes", "tkm", "trainskm"):
        if m in df.columns:
            return m
    return None


def _dims(df: pd.DataFrame, keys: list[str], name: str) -> list[str]:
    return COMBINATION_OVERRIDES.get(name, [k for k in keys if k != "annee"])


def _result(controle: str, table: str, statut: str, detail: str, valeur: float | None = None) -> dict:
    return {"controle": controle, "table": table, "statut": statut, "detail": detail, "valeur": valeur}


def profile(tables: dict[str, pd.DataFrame]) -> dict:
    """Lignes et total publié par table et par année (enregistré dans le manifeste)."""
    out = {}
    for name, df in sorted(tables.items()):
        if "annee" not in df.columns:
            continue
        m = _main_measure(df)
        g = df.groupby("annee")
        years = {str(int(y)): {"lignes": int(n)} for y, n in g.size().items()}
        if m:
            for y, s in g[m].sum(min_count=1).items():
                years[str(int(y))]["total_" + m] = None if pd.isna(s) else float(s)
        out[name] = {"lignes": int(len(df)), "mesure": m, "annees": years}
    return out


def internal_checks(tables: dict[str, pd.DataFrame], keys: dict[str, list[str]]) -> list[dict]:
    results = []
    for name, df in sorted(tables.items()):
        if "annee" not in df.columns or df.empty:
            continue
        years = sorted(int(y) for y in df["annee"].unique())
        missing = sorted(set(range(years[0], years[-1] + 1)) - set(years))
        results.append(_result("annees_contigues", name, "echec" if missing else "ok",
                               f"années {years[0]}-{years[-1]}" + (f", manquantes : {missing}" if missing else ""),
                               len(missing)))
        if name in NO_COMBINATION_CHECK:
            continue
        dims = _dims(df, keys[name], name)
        real = df
        for d in dims:
            real = real[real[d].astype(str) != CONF_CODE]
        combos = {y: set(map(tuple, g[dims].astype(str).drop_duplicates().to_numpy())) for y, g in real.groupby("annee")}
        lost = []
        for prev, cur in zip(years, years[1:]):
            if name in PARTIAL_LAST_YEAR and cur == years[-1]:
                continue
            gone = combos.get(prev, set()) - combos.get(cur, set())
            lost += [(cur, c) for c in sorted(gone)]
        detail = f"comparées sur {', '.join(dims)}" + (f" ; disparues : {lost[:5]}" if lost else "")
        results.append(_result("combinaisons_stables", name, "echec" if lost else "ok", detail, len(lost)))
    return results


def compare_with_previous(current: dict, previous: dict | None) -> list[dict]:
    if not previous:
        return [_result("comparaison_execution_precedente", "*", "non_evalue",
                        "aucune exécution réussie précédente avec un profil de volume")]
    results = []
    for name, old in sorted(previous.items()):
        new = current.get(name)
        if new is None:
            results.append(_result("table_presente", name, "echec", "table présente à l'exécution précédente, absente ici"))
            continue
        gone = sorted(set(old["annees"]) - set(new["annees"]))
        fewer, revised = [], []
        for y, o in sorted(old["annees"].items()):
            n = new["annees"].get(y)
            if n is None:
                continue
            if n["lignes"] < o["lignes"]:
                fewer.append(f"{y} : {o['lignes']} -> {n['lignes']}")
            key = f"total_{old.get('mesure')}"
            if o.get(key) and n.get(key) is not None and abs(n[key] - o[key]) / o[key] > TOLERANCE:
                revised.append(f"{y} : {o[key]:,.0f} -> {n[key]:,.0f}")
        results.append(_result("annees_conservees", name, "echec" if gone else "ok",
                               f"années disparues : {gone}" if gone else "aucune année disparue", len(gone)))
        results.append(_result("lignes_non_diminuees", name, "echec" if fewer else "ok",
                               "; ".join(fewer[:5]) or "aucune année avec moins de lignes", len(fewer)))
        results.append(_result("totaux_passes_stables", name, "alerte" if revised else "ok",
                               "; ".join(revised[:5]) or f"écart ≤ {TOLERANCE:.1%}", len(revised)))
        added = sorted(set(new["annees"]) - set(old["annees"]))
        results.append(_result("nouvelles_annees", name, "info" if added else "ok",
                               f"nouvelles années : {added}" if added else "pas de nouvelle année", len(added)))
    for name in sorted(set(current) - set(previous)):
        results.append(_result("nouvelle_table", name, "info", "table absente de l'exécution précédente"))
    return results


def volume_checks(tables: dict[str, pd.DataFrame], keys: dict[str, list[str]],
                  previous: dict | None = None) -> tuple[list[dict], dict]:
    """Retourne (contrôles, profil) ; lève VolumeError si un contrôle bloquant échoue."""
    current = profile(tables)
    results = internal_checks(tables, keys) + compare_with_previous(current, previous)
    failed = [r for r in results if r["statut"] == "echec"]
    if failed:
        raise VolumeError("Contrôle de volume en échec : " + " | ".join(f"{r['table']} {r['controle']} ({r['detail']})"
                                                                        for r in failed[:5]))
    return results, current
