"""Règles de la couche bronze : fidélité à la source, idempotence, refus d'une source mal structurée."""
from __future__ import annotations

import pandas as pd
import pytest

from conftest import set_cells, write_csv
from rail_pipeline import bronze


def test_bronze_conserve_le_texte_brut(csv_file, raw):
    raw = set_cells(raw, "nd", ["TONNES"], ANNEE="2014", TYPE_CODE="1", MOIS="2014-01")
    write_csv(raw, csv_file)
    r = bronze.ingest_raw_file(csv_file)
    b = bronze.read_bronze(r.bronze_path)

    assert b[raw.columns].equals(raw)  # cellule par cellule
    assert (b["NST_2_CODE"] == "01").any()  # zéro initial conservé
    assert (b["TONNES"] == "nd").sum() == 1 and (b["TRAINSKM"] == "").any()
    assert list(b["_row_number"]) == list(range(1, len(raw) + 1))
    assert {"_source_file", "_source_sha256", "_ingested_at"} <= set(b.columns)


def test_bronze_est_idempotent(csv_file):
    first = bronze.ingest_raw_file(csv_file)
    mtime = pd.Timestamp(bronze.partition_path(first.source_sha256).stat().st_mtime_ns)
    second = bronze.ingest_raw_file(csv_file)

    assert (first.status, second.status) == ("ingere", "deja_ingere")
    assert pd.Timestamp(bronze.partition_path(first.source_sha256).stat().st_mtime_ns) == mtime  # pas réécrit
    assert list(bronze.read_ingestion_log()["status"]) == ["ingere", "deja_ingere"]


def test_force_reecrit_la_partition(csv_file):
    bronze.ingest_raw_file(csv_file)
    assert bronze.ingest_raw_file(csv_file, force=True).status == "ingere"


def test_un_fichier_modifie_cree_une_nouvelle_partition(csv_file, raw):
    first = bronze.ingest_raw_file(csv_file)
    write_csv(set_cells(raw, "999", ["TONNES"], ANNEE="2014", RID_CODE="8"), csv_file)
    second = bronze.ingest_raw_file(csv_file)

    assert second.source_sha256 != first.source_sha256
    assert bronze.partition_path(first.source_sha256).exists()  # l'historique est conservé
    assert bronze.latest_partition() == bronze.partition_path(second.source_sha256)


def test_refuse_une_colonne_renommee(csv_file, raw):
    write_csv(raw.rename(columns={"TONNES": "TONNAGE"}), csv_file)
    with pytest.raises(ValueError, match="Colonnes manquantes : \\['TONNES'\\]"):
        bronze.ingest_raw_file(csv_file)
    assert bronze.read_ingestion_log().empty  # rien n'est journalisé comme ingéré


def test_refuse_un_autre_separateur(csv_file, raw):
    raw.to_csv(csv_file, sep=",", index=False)
    with pytest.raises(ValueError, match="Structure inattendue"):
        bronze.ingest_raw_file(csv_file)


def test_refuse_un_fichier_non_utf8(csv_file, raw):
    raw.to_csv(csv_file, sep=";", index=False, encoding="latin-1")  # "é" des libellés en latin-1
    with pytest.raises(ValueError, match="UTF-8"):
        bronze.ingest_raw_file(csv_file)


def test_refuse_un_fichier_absent(isolated_dirs):
    with pytest.raises(FileNotFoundError):
        bronze.ingest_raw_file(isolated_dirs / "absent.csv")
