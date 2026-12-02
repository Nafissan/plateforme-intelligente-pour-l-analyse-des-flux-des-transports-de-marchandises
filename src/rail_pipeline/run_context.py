"""Journalisation et manifeste d'exécution : ce qui rend une exécution traçable et rejouable.

Chaque exécution du pipeline a un identifiant (run_id) et produit :
    logs/pipeline/<run_id>.log              journal lisible (une ligne par événement, horodatée UTC)
    data/runs/<run_id>/manifest.json        manifeste : de quoi refaire et vérifier l'exécution
    data/runs/<run_id>/dq_metrics.parquet   indicateurs qualité avant/après chaque étape

Le manifeste fige tout ce qui détermine le résultat :
- l'empreinte du fichier source (sha256) ;
- l'empreinte du code du pipeline (code_sha256 : modules Python + requêtes SQL) ;
- les versions de Python et des bibliothèques ;
- les paramètres (seuils) ;
- l'empreinte de chaque fichier silver produit.
Deux exécutions avec la même source, le même code et les mêmes versions doivent produire les mêmes
empreintes de sortie : verify_reproducibility.py le vérifie.

Une exécution peut être reprise par son run_id : c'est ce que fait le DAG Airflow, dont chaque tâche
tourne dans un processus séparé mais écrit dans le même manifeste et le même journal.
"""
from __future__ import annotations

import hashlib
import json
import logging
import platform
import re
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path

import pandas as pd

from rail_pipeline.storage import log_dir, runs_dir

LOGGER_NAME = "rail_pipeline"
PACKAGES = ["pandas", "numpy", "pyarrow", "SQLAlchemy", "psycopg2-binary", "apache-airflow"]
_PACKAGE_DIR = Path(__file__).resolve().parent


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]


def sanitize_run_id(run_id: str) -> str:
    """Rend un identifiant (ex. run_id Airflow 'manual__2026-11-14T04:29:00+00:00') utilisable comme nom de fichier."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _code_files() -> list[tuple[str, Path]]:
    """Fichiers qui définissent les traitements : paquet Python et projet dbt (modèles, macros, seeds, tests)."""
    from rail_pipeline.dbt_runner import project_dir

    files = [(f"rail_pipeline/{p.relative_to(_PACKAGE_DIR).as_posix()}", p) for p in _PACKAGE_DIR.rglob("*")
             if p.suffix in {".py", ".sql"} and "__pycache__" not in p.parts]
    dbt = project_dir()
    if dbt.is_dir():
        files += [(f"dbt/{p.relative_to(dbt).as_posix()}", p) for p in dbt.rglob("*")
                  if p.suffix in {".sql", ".yml", ".csv"} and not {"target", "logs"} & set(p.relative_to(dbt).parts)]
    return sorted(files)


def code_fingerprint() -> str:
    """Empreinte du code du pipeline (Python et dbt), dans un ordre fixe."""
    h = hashlib.sha256()
    for name, path in _code_files():
        h.update(name.encode())
        h.update(path.read_bytes().replace(b"\r\n", b"\n"))  # fins de ligne Windows/Linux : même empreinte
    return h.hexdigest()


def environment() -> dict:
    versions = {}
    for pkg in PACKAGES:
        try:
            versions[pkg] = metadata.version(pkg)
        except metadata.PackageNotFoundError:
            versions[pkg] = None
    return {"python": platform.python_version(), "platform": platform.platform(), "packages": versions,
            "dbt": _dbt_version()}


def _dbt_version() -> dict | None:
    """Versions de dbt, installé dans son propre environnement : lues avec le Python de cet environnement."""
    import os
    import shutil
    import subprocess

    exe = shutil.which(os.environ.get("DBT_EXECUTABLE", "dbt"))
    if not exe:
        return None
    python = Path(exe).resolve().parent / "python"
    code = "import importlib.metadata as m, json; print(json.dumps({p: m.version(p) for p in ('dbt-core', 'dbt-postgres')}))"
    try:
        out = subprocess.run([str(python), "-c", code], capture_output=True, text=True, timeout=60)
        return json.loads(out.stdout) if out.returncode == 0 else None
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


class RunContext:
    def __init__(self, run_id: str | None = None):
        self.run_id = sanitize_run_id(run_id) if run_id else new_run_id()
        self.dir = runs_dir() / self.run_id
        self.dir.mkdir(parents=True, exist_ok=True)
        self.manifest_path = self.dir / "manifest.json"
        self.metrics_path = self.dir / "dq_metrics.parquet"
        self.log = self._setup_logger()

        if self.manifest_path.exists():
            self.manifest = json.loads(self.manifest_path.read_text(encoding="utf-8"))
            self.log.info("Reprise de l'exécution %s", self.run_id)
        else:
            from rail_pipeline.missing_values import MAX_BACKTEST_WAPE
            from rail_pipeline.quality import TOLERANCE

            self.manifest = {
                "run_id": self.run_id,
                "status": "en_cours",
                "started_at": utc_now(),
                "finished_at": None,
                "error": None,
                "code_sha256": code_fingerprint(),
                "environment": environment(),
                "parameters": {"max_backtest_wape": MAX_BACKTEST_WAPE, "tolerance_additivite": TOLERANCE},
                "sources": {},
                "stages": [],
                "outputs": {},
            }
            self._save()
            self.log.info("Début de l'exécution %s (code %s, Python %s)", self.run_id,
                          self.manifest["code_sha256"][:12], self.manifest["environment"]["python"])

    # --- journal ---------------------------------------------------------------------

    def _setup_logger(self) -> logging.LoggerAdapter:
        logger = logging.getLogger(LOGGER_NAME)
        logger.setLevel(logging.INFO)
        logger.propagate = False  # évite le double affichage sous Airflow
        for h in [h for h in logger.handlers if getattr(h, "_rail_pipeline", False)]:
            logger.removeHandler(h)
            h.close()

        fmt = logging.Formatter("%(asctime)s %(levelname)-7s [%(run_id)s] %(message)s", "%Y-%m-%dT%H:%M:%SZ")
        fmt.converter = time.gmtime
        run_id = self.run_id

        def add_run_id(record: logging.LogRecord) -> bool:  # tous les modules, même sans LoggerAdapter
            record.run_id = run_id
            return True

        log_dir().mkdir(parents=True, exist_ok=True)
        for handler in (logging.FileHandler(log_dir() / f"{self.run_id}.log", encoding="utf-8"),
                        logging.StreamHandler(sys.stdout)):
            handler.setFormatter(fmt)
            handler.addFilter(add_run_id)
            handler._rail_pipeline = True
            logger.addHandler(handler)
        return logging.LoggerAdapter(logger, {"run_id": self.run_id})

    # --- manifeste -------------------------------------------------------------------

    def _save(self) -> None:
        tmp = self.manifest_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.manifest, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        tmp.replace(self.manifest_path)

    def set(self, key: str, value) -> None:
        self.manifest[key] = value
        self._save()

    @contextmanager
    def stage(self, name: str):
        """Chronomètre une étape, la journalise et l'inscrit au manifeste (succès ou échec)."""
        entry = {"name": name, "status": "en_cours", "started_at": utc_now(), "duration_s": None, "details": {}}
        # une étape rejouée (nouvelle tentative Airflow) remplace la précédente
        self.manifest["stages"] = [s for s in self.manifest["stages"] if s["name"] != name] + [entry]
        self._save()
        self.log.info("Étape %s : début", name)
        start = time.perf_counter()
        try:
            yield entry["details"]
        except Exception as err:
            entry.update(status="echec", duration_s=round(time.perf_counter() - start, 3), error=f"{type(err).__name__}: {err}")
            self._save()
            self.log.error("Étape %s : échec (%s)", name, entry["error"])
            raise
        entry.update(status="succes", duration_s=round(time.perf_counter() - start, 3))
        self._save()
        self.log.info("Étape %s : terminée en %.2f s", name, entry["duration_s"])

    def add_metrics(self, metrics: pd.DataFrame) -> None:
        """Ajoute des indicateurs qualité ; ceux d'une étape rejouée remplacent les anciens."""
        metrics = metrics.assign(run_id=self.run_id)
        if self.metrics_path.exists():
            old = pd.read_parquet(self.metrics_path)
            metrics = pd.concat([old[~old["stage"].isin(metrics["stage"].unique())], metrics], ignore_index=True)
        metrics = metrics.sort_values(["stage_order", "table_name", "column_name", "metric"], na_position="first")
        metrics.to_parquet(self.metrics_path, index=False)

    def metrics(self) -> pd.DataFrame:
        return pd.read_parquet(self.metrics_path) if self.metrics_path.exists() else pd.DataFrame()

    def finish(self, status: str = "succes", error: str | None = None) -> None:
        self.manifest.update(status=status, finished_at=utc_now(), error=error)
        self._save()
        level = logging.INFO if status == "succes" else logging.ERROR
        self.log.log(level, "Fin de l'exécution %s : %s%s", self.run_id, status, f" ({error})" if error else "")


def latest_manifest(status: str | None = "succes") -> dict | None:
    """Dernier manifeste (par ordre de run_id, donc chronologique pour les run_id générés ici)."""
    manifests = []
    for path in runs_dir().glob("*/manifest.json"):
        m = json.loads(path.read_text(encoding="utf-8"))
        if status is None or m.get("status") == status:
            manifests.append(m)
    return max(manifests, key=lambda m: m["started_at"], default=None)
