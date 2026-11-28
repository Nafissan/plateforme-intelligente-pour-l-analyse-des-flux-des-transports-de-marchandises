"""Ingestion du CSV brut dans la couche bronze (data/bronze/rail_freight/), journalisée.

Le fichier est copié en Parquet sans transformation des valeurs (tout en texte), avec son empreinte
SHA-256, le numéro de chaque ligne et la date d'ingestion. Un fichier déjà ingéré n'est pas réécrit.
Indicateurs qualité mesurés : source et bronze (data/runs/<run_id>/).

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/bronze_ingest.py
    docker compose run --rm python python src/scripts/bronze_ingest.py --file data/raw/autre.csv
    docker compose run --rm python python src/scripts/bronze_ingest.py --force   # réécrire
"""
from __future__ import annotations

import argparse

from rail_pipeline.pipeline import log_comparison, stage_bronze
from rail_pipeline.run_context import RunContext
from rail_pipeline.storage import raw_dir

DEFAULT_FILE = raw_dir() / "Rail-transport-de-marchandises-par-annee_2025-01.csv"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", default=str(DEFAULT_FILE), help="CSV brut à ingérer")
    parser.add_argument("--force", action="store_true", help="réécrire même si ce fichier a déjà été ingéré")
    args = parser.parse_args()

    ctx = RunContext()
    try:
        stage_bronze(ctx, args.file, force=args.force)
        log_comparison(ctx)
        ctx.finish("succes")
    except Exception as err:
        ctx.finish("echec", f"{type(err).__name__}: {err}")
        raise


if __name__ == "__main__":
    main()
