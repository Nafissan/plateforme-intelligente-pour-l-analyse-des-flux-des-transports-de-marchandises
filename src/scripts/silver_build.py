"""Construction de la couche silver à partir des dernières ingestions bronze, journalisée.

Étapes (modules dans src/rail_pipeline/) :
  1. silver_transform.py + missing_values.py : fichier annuel (déduction, estimation validée par
     backtest, agrégat confidentiel) ;
  2. silver_regional.py : fichiers par origine, par destination, par type de flux (zéros structurels,
     croisement origine/destination, agrégats confidentiels) ;
  3. silver_technique.py, silver_modes.py : conventionnel/combiné, multimodal ;
  4. quality.py, quality_cross.py : contrôles d'additivité et entre fichiers ;
  5. volume.py : contrôle de volume (dans l'exécution et par rapport à la dernière exécution réussie).
La valeur publiée n'est jamais modifiée. Indicateurs qualité avant et après (data/runs/<run_id>/).

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/silver_build.py
"""
from __future__ import annotations

from rail_pipeline.pipeline import log_comparison, stage_silver
from rail_pipeline.run_context import RunContext


def main() -> None:
    ctx = RunContext()
    try:
        stage_silver(ctx)
        log_comparison(ctx)
        ctx.finish("succes")
    except Exception as err:
        ctx.finish("echec", f"{type(err).__name__}: {err}")
        raise


if __name__ == "__main__":
    main()
