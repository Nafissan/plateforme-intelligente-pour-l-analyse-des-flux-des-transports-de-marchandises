"""Ingestion des six CSV bruts de data/raw/ dans la couche bronze (data/bronze/<source>/), journalisée.

Chaque fichier est copié en Parquet sans transformation des valeurs (tout en texte), avec son empreinte
SHA-256, le numéro de chaque ligne et la date d'ingestion. Un fichier déjà ingéré n'est pas réécrit.
Le fichier retenu pour une source est le dernier (ordre des noms) qui correspond à son motif
(voir src/rail_pipeline/sources.py). Indicateurs qualité : source et bronze (data/runs/<run_id>/).

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/bronze_ingest.py
    docker compose run --rm python python src/scripts/bronze_ingest.py --force   # réécrire
"""
from __future__ import annotations

import argparse

from rail_pipeline.pipeline import log_comparison, stage_bronze
from rail_pipeline.run_context import RunContext


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw-dir", default=None, help="dossier des CSV bruts (défaut : data/raw)")
    parser.add_argument("--force", action="store_true", help="réécrire même si un fichier a déjà été ingéré")
    args = parser.parse_args()

    ctx = RunContext()
    try:
        stage_bronze(ctx, args.raw_dir, force=args.force)
        log_comparison(ctx)
        ctx.finish("succes")
    except Exception as err:
        ctx.finish("echec", f"{type(err).__name__}: {err}")
        raise


if __name__ == "__main__":
    main()
