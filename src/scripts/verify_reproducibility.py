"""Vérifie qu'une exécution passée se reproduit à l'identique.

Reprend le manifeste d'une exécution réussie (la dernière par défaut), reconstruit la couche silver
depuis la même partition bronze dans un dossier temporaire, puis compare :
- l'empreinte du code et les versions des bibliothèques (différences signalées) ;
- l'empreinte de chaque fichier silver produit (doivent être identiques).

Code de sortie : 0 si identique, 1 sinon. Utilisable en intégration continue.

Lancement (depuis la racine du projet) :
    docker compose run --rm python python src/scripts/verify_reproducibility.py
    docker compose run --rm python python src/scripts/verify_reproducibility.py --run-id <run_id>
"""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

from rail_pipeline import bronze
from rail_pipeline.run_context import code_fingerprint, environment, latest_manifest
from rail_pipeline.silver import build_silver
from rail_pipeline.storage import runs_dir


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", default=None, help="exécution de référence (défaut : dernière réussie)")
    args = parser.parse_args()

    if args.run_id:
        manifest = json.loads((runs_dir() / args.run_id / "manifest.json").read_text(encoding="utf-8"))
    else:
        manifest = latest_manifest("succes")
    if not manifest:
        print("Aucune exécution réussie trouvée : lancez d'abord run_pipeline.py")
        return 1
    expected = manifest.get("outputs", {}).get("silver")
    if not expected:
        print(f"L'exécution {manifest['run_id']} n'a pas produit de silver")
        return 1
    print(f"Référence : exécution {manifest['run_id']} ({manifest['started_at']})")

    # contexte : mêmes code et versions ? (une différence explique un écart, sans en être un en soi)
    code_now = code_fingerprint()
    print(f"  code      : {'identique' if code_now == manifest['code_sha256'] else 'MODIFIÉ depuis la référence'}")
    env_ref, env_now = manifest["environment"], environment()
    diffs = {k: (env_ref["packages"].get(k), v) for k, v in env_now["packages"].items() if env_ref["packages"].get(k) != v}
    if env_ref["python"] != env_now["python"]:
        diffs["python"] = (env_ref["python"], env_now["python"])
    print(f"  versions  : {'identiques' if not diffs else 'DIFFÉRENTES ' + str(diffs)}")

    partition = bronze.partition_path(manifest["source"]["sha256"])
    if not partition.exists():
        print(f"Partition bronze introuvable : {partition}")
        return 1

    with tempfile.TemporaryDirectory() as tmp:
        actual = build_silver(partition, out_dir=Path(tmp))["hashes"]

    differing = sorted(name for name in expected.keys() | actual.keys() if expected.get(name) != actual.get(name))
    if differing:
        print(f"NON REPRODUCTIBLE : {len(differing)} fichier(s) différent(s) : {differing}")
        return 1
    print(f"REPRODUCTIBLE : {len(actual)} fichiers silver identiques octet par octet")
    return 0


if __name__ == "__main__":
    sys.exit(main())
