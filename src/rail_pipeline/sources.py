"""Registre des sources de données du projet.

Chaque source a un identifiant stable, un motif de nom de fichier dans data/raw/ et la structure
attendue (séparateur, colonnes). Le bronze refuse un fichier qui ne correspond pas à sa structure.

Pour une nouvelle version d'une source (ex. « ...par-annee.2026-01.csv »), il suffit de déposer le
fichier dans data/raw/ : le motif la reconnaît, et la version la plus récente (dernière par ordre de
nom) est utilisée.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from rail_pipeline.storage import raw_dir

SDES = "SDES (Service des données et études statistiques), data.gouv.fr, Licence Ouverte"


@dataclass(frozen=True)
class Source:
    id: str
    titre: str
    motif: str                 # motif de nom de fichier dans data/raw/
    sep: str
    colonnes: tuple[str, ...]
    mesures: tuple[str, ...]   # colonnes de mesures, pour les indicateurs qualité du brut
    cle: tuple[str, ...]       # colonnes qui identifient une ligne
    producteur: str = SDES


SOURCES: dict[str, Source] = {s.id: s for s in [
    Source(
        "rail_annuel", "Rail : transport de marchandises par année",
        "Rail-transport-de-marchandises-par-annee*.csv", ";",
        ("ANNEE", "TYPE_CODE", "TYPE_LIBELLE", "NST_2_CODE", "NST_2_LIBELLE", "MOIS", "RID_CODE", "RID_LIBELLE",
         "TONNES", "TKM", "TRAINSKM"),
        ("TONNES", "TKM", "TRAINSKM"),
        ("ANNEE", "TYPE_CODE", "NST_2_CODE", "MOIS", "RID_CODE")),
    Source(
        "rail_origine", "Rail : transport de marchandises par région d'origine, par année",
        "Rail-transport-de-marchandises-par-region-dorigine*.csv", ";",
        ("ANNEE", "PAYS_ORIG_CODE", "PAYS_ORIG_LIBELLE", "REG_ORIG_CODE", "REG_ORIG_LIBELLE", "TYPE_CODE",
         "TYPE_LIBELLE", "REGR_NST_CODE", "REGR_NST_LIBELLE", "NST_2_CODE", "NST_2_LIBELLE", "PAYS_DEST_CODE",
         "PAYS_DEST_LIBELLE", "REG_DEST_CODE", "REG_DEST_LIBELLE", "TONNES", "TKM"),
        ("TONNES", "TKM"),
        ("ANNEE", "REG_ORIG_CODE", "TYPE_CODE", "REGR_NST_CODE", "NST_2_CODE", "REG_DEST_CODE")),
    Source(
        "rail_destination", "Rail : transport de marchandises par région de destination, par année",
        "Rail-transport-de-marchandises-par-region-de-destination*.csv", ";",
        ("ANNEE", "PAYS_DEST_CODE", "PAYS_DEST_LIBELLE", "REG_DEST_CODE", "REG_DEST_LIBELLE", "TYPE_CODE",
         "TYPE_LIBELLE", "REGR_NST_CODE", "REGR_NST_LIBELLE", "NST_2_CODE", "NST_2_LIBELLE", "PAYS_ORIG_CODE",
         "PAYS_ORIG_LIBELLE", "REG_ORIG_CODE", "REG_ORIG_LIBELLE", "TONNES", "TKM"),
        ("TONNES", "TKM"),
        ("ANNEE", "REG_DEST_CODE", "TYPE_CODE", "REGR_NST_CODE", "NST_2_CODE", "REG_ORIG_CODE")),
    Source(
        "rail_flux_region", "Rail : transport de marchandises par type de flux, selon la région française et par année",
        "Rail-transport-de-marchandises-par-type-de-flux*.csv", ";",
        ("ANNEE", "REG_CODE", "REG_LIBELLE", "TYPE_FLUX_CODE", "TYPE_FLUX_LIBELLE", "NST_2_CODE", "NST_2_LIBELLE",
         "TONNES", "TKM"),
        ("TONNES", "TKM"),
        ("ANNEE", "REG_CODE", "TYPE_FLUX_CODE", "NST_2_CODE")),
    Source(
        "rail_technique", "Rail : transport de marchandises, conventionnel et combiné",
        "Rail-transport-de-marchandises-conventionnel-et-combine*.csv", ";",
        ("ANNEE", "ACHEM_CODE", "ACHEM_LIBELLE", "COND_CODE", "COND_LIBELLE", "TONNES", "TKM", "UTI_CH", "UTI_V",
         "UTI_CH_EVP", "UTI_V_EVP"),
        ("TONNES", "TKM", "UTI_CH", "UTI_V", "UTI_CH_EVP", "UTI_V_EVP"),
        ("ANNEE", "ACHEM_CODE", "COND_CODE")),
    Source(
        "tkm_modes", "Tonnes-kilomètres de marchandises transportées par mode (ferroviaire, fluvial, routier) par région d'origine",
        "tonnes-kilometres-de-marchandises-transportees-par-mode*.csv", ",",
        ("date_mesure", "geocode_region", "libelle_region", "mode_transport", "valeur"),
        ("valeur",),
        ("date_mesure", "geocode_region", "mode_transport"),
        producteur="Non indiqué dans le fichier (codes géographiques INSEE)"),
]}


def find_source_file(source_id: str, directory: Path | None = None) -> Path:
    """Fichier le plus récent d'une source dans data/raw/ (dernier par ordre de nom)."""
    source = SOURCES[source_id]
    matches = sorted(Path(directory or raw_dir()).glob(source.motif))
    if not matches:
        raise FileNotFoundError(f"Aucun fichier pour la source {source_id} ({source.motif}) dans {directory or raw_dir()}")
    return matches[-1]
