# Pipeline fret : Airflow + PostgreSQL + Parquet + dbt (Docker)

```
data/raw/ (6 CSV) ─► BRONZE ──────────► SILVER ─────────────────────► STAGING ──► dbt ─────────────► DWH + MARTS
 (versionnés)        copie brute,        typé, découpé, valeurs          (Postgres,   seeds, modèles,     étoile contrainte
                     empreinte, date     manquantes traitées, contrôles  COPY)        tests ; build      + 16 data marts
                     (Parquet)           de cohérence et de volume                    dans __next puis   + schéma meta
                                         (Parquet)                                    échange atomique

À chaque étape : journal, manifeste d'exécution, indicateurs qualité avant/après (par source).
Orchestré par Airflow, ou lancé à la main via le conteneur Python.
```

Sources (motifs de nom dans `src/rail_pipeline/sources.py`, toutes dans `data/raw/`) :

| Source | Fichier | Contenu |
|---|---|---|
| `rail_annuel` | Rail-transport-de-marchandises-par-annee | National, 1980-2025 : total, type de trafic, mois, marchandise, matières dangereuses |
| `rail_origine` | …-par-region-dorigine… | Par zone de chargement (région, pays), 2016-2025, avec matrice des flux |
| `rail_destination` | …-par-region-de-destination… | Par zone de déchargement, 2016-2025, même matrice vue de l'autre côté |
| `rail_flux_region` | …-par-type-de-flux… | Région française × type de flux (interne, entrant, sortant), 2016-2025 |
| `rail_technique` | …-conventionnel-et-combine… | Conventionnel / combiné, conditionnement, unités intermodales, 2016-2025 |
| `tkm_modes` | tonnes-kilometres-…-par-mode… | t-km ferroviaire, fluvial, routier par région d'origine, 2011-2024 (source distincte) |

Pourquoi des fichiers Parquet locaux plutôt qu'un stockage objet (MinIO) : voir le document
« Choix de stockage : Parquet local plutôt que MinIO ».

## Prérequis
- Docker Desktop (Windows/Mac) ou Docker Engine + plugin Compose (Linux)
- Git
- 4 Go de RAM disponibles pour Docker minimum

## Démarrage (n'importe quelle machine)

```bash
git clone <url-du-depot> && cd <dossier>

# 1. Créer le fichier de configuration
cp .env.example .env
```

Éditez `.env` et remplissez les mots de passe et les deux clés.

Génération des clés :

```bash
# Linux / Mac / Git Bash
openssl rand -base64 32 | tr '+/' '-_'     # -> AIRFLOW_FERNET_KEY
openssl rand -hex 32                        # -> AIRFLOW_SECRET_KEY

# Sans openssl (Windows PowerShell, via Docker)
docker run --rm python:3.11-slim python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
docker run --rm python:3.11-slim python -c "import os;print(os.urandom(32).hex())"
```

Sous **Linux**, mettez aussi votre UID dans `.env` : `AIRFLOW_UID=` suivi du résultat de `id -u`.

```bash
# 2. Les six CSV bruts doivent se trouver dans data/raw/ (déjà là s'ils sont versionnés)
# 3. Construire et démarrer
docker compose up -d --build
```

Le premier démarrage prend quelques minutes (construction de l'image, initialisation de la base).

## Accès
| Service | Adresse |
|---|---|
| Airflow | http://localhost:8080 (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`) |
| PostgreSQL | `localhost:5432`, base `rail_data`, utilisateur `rail`, schémas `dwh`, `marts`, `meta` (et `staging`) |

## Lancer le pipeline

**Avec Airflow** : activez puis déclenchez le DAG `rail_freight_ingest`
(tâches bronze → silver → warehouse → finalize).

**Sans Airflow, avec le conteneur Python** :

```bash
docker compose run --rm python python src/scripts/run_pipeline.py          # tout, PostgreSQL compris
docker compose run --rm python python src/scripts/run_pipeline.py --no-db  # bronze + silver seulement
docker compose run --rm python python src/scripts/bronze_ingest.py         # étape bronze seule
docker compose run --rm python python src/scripts/silver_build.py          # étape silver seule
docker compose run --rm python python src/scripts/warehouse_build.py       # staging + dbt seuls
docker compose run --rm python python src/scripts/verify_reproducibility.py
docker compose run --rm python python -m pytest                            # tests
```

## Couche bronze : copie fidèle de chaque source

`data/bronze/<source>/source=<empreinte>/data.parquet`

- Toutes les cellules restent du **texte**, exactement comme dans le CSV (`nd`, `secret`, vides, `01`).
- Chaque ligne porte `_row_number`, `_source_file`, `_source_sha256` et `_ingested_at` (UTC).
- **Idempotente** : un fichier déjà ingéré (même empreinte) n'est pas réécrit ; `--force` pour le réécrire.
  Un fichier modifié crée une nouvelle partition, l'historique est conservé.
- Chaque ingestion est journalisée dans `data/bronze/_ingestion_log.csv` (colonne `source_id`).
- Une source qui change de structure (colonne renommée, autre séparateur, autre encodage) est refusée.
- Pour une source, le fichier retenu est le dernier de `data/raw/` (ordre des noms) qui correspond à son motif.

## Couche silver : données nettoyées, complétées et contrôlées

`data/silver/*.parquet` + `_quality_report.json` — 16 tables de faits et 3 dimensions.

### Tables

Les fichiers empilent plusieurs niveaux d'agrégation qui se recoupent : additionner toutes leurs lignes
compterait plusieurs fois le même trafic. Le silver sépare chaque niveau dans sa table.

| Source | Table | Lignes | Clés |
|---|---|---|---|
| `rail_annuel` | `total_annuel` | 46 | annee |
| | `annuel_par_type` | 184 | annee, type_code |
| | `mensuel_par_type` | 1 536 | annee, mois, type_code |
| | `annuel_par_marchandise` | 360 | annee, nst_2_code |
| | `annuel_type_marchandise` | 840 | annee, type_code, nst_2_code (dont 40 `CONF`) |
| | `annuel_matieres_dangereuses` | 54 | annee, rid_code |
| `rail_origine` + `rail_destination` | `region_total` | 382 | annee, sens, zone_code |
| | `region_type` | 532 | annee, sens, zone_code, type_code (depuis 2019) |
| | `region_groupe_nst` | 1 695 | annee, sens, zone_code, groupe_code |
| | `region_nst` | 7 975 | annee, sens, zone_code, nst_code |
| | `flux_od` | 3 650 | annee, zone_orig, zone_dest, type_code (fusion des deux fichiers) |
| `rail_flux_region` | `region_flux` | 650 | annee, region_code, type_flux_code |
| | `region_flux_nst` | 13 457 | annee, region_code, type_flux_code, nst_code |
| `rail_technique` | `technique` | 27 | annee, technique_code (+ technique_groupe) |
| | `conditionnement` | 30 | annee, conditionnement_code (depuis 2020) |
| `tkm_modes` | `mode_region` | 647 | annee, zone_code, mode_code |
| `rail_annuel` | `dim_type_trafic`, `dim_marchandise_nst`, `dim_rid` | 4, 21, 6 | libellés |

`sens` vaut `origine` (zone de chargement) ou `destination` (zone de déchargement). Les zones sont
**harmonisées** entre sources (`geo.py`) : régions INSEE, pays en code ISO (`BEX` → `BE`), `FR99` France
non précisée, `XX` autres pays, `NP`/`ZZ` (multimodal), `CONF` agrégat confidentiel. Un code inconnu
arrête le traitement.

### Trois colonnes par mesure

| Colonne | Contenu |
|---|---|
| `tonnes` | Valeur **publiée** par la source dans cette ligne, jamais modifiée (NULL si absente) |
| `tonnes_complete` | Valeur publiée, ou complétée de façon justifiée (voir ci-dessous) |
| `tonnes_qualite` | `observee`, `recuperee`, `deduite`, `estimee`, `agregat_confidentiel`, `non_disponible`, `confidentielle`, `non_publiee`, `sans_objet` |

Même principe pour `tkm`, `trainskm` et les unités intermodales (`uti_ch`, `uti_v`, `uti_ch_evp`, `uti_v_evp`).

### Traitement des valeurs manquantes

Chaque méthode d'estimation est **testée par backtest** à chaque exécution, sur les années où la vraie
valeur est connue ; elle n'est appliquée que si l'erreur reste sous 5 % (`MAX_BACKTEST_WAPE`).
Une valeur secrète n'est **jamais** reconstituée individuellement.

| Source | Valeurs | Traitement | Qualité |
|---|---|---|---|
| annuel | Tonnes par marchandise `nd` avec tkm = 0 (13) | 0 : sans distance parcourue, pas de tonnage | `deduite` |
| annuel | Tonnes mensuelles 1994-2013 (960) | Annuel du type réparti au prorata des tkm mensuels (backtest 2,2 %) | `estimee` |
| annuel | Trains-km mensuels 2014-2018 (240) | Même méthode (backtest 2,4 %) | `estimee` |
| annuel | Secrets type × NST (316) | Leur somme exacte en ligne `CONF` par type-année (40) | `agregat_confidentiel` |
| annuel | Trains-km par type 1980-2013, tonnes par marchandise 2008-2015 | Non estimés : backtest au-delà de 5 % | `non_disponible` |
| régional | Matrice des flux : combinaisons impossibles (trajet « intérieur » vers l'étranger…) (7 220) | Retirées : toutes valent 0 ; une valeur non nulle arrête le pipeline | — |
| régional | Flux secret dans un fichier, publié dans l'autre (3) | Valeur de l'autre fichier ; deux valeurs publiées différentes arrêtent le pipeline | `recuperee` |
| régional | Secrets par zone, marchandise, groupe, type de flux | Somme exacte en ligne `CONF` (592 + 457), par différence avec un total connu | `agregat_confidentiel` |
| technique | Unités intermodales du conventionnel (92 cellules) | Pas de sens : jamais 0 | `sans_objet` |
| multimodal | Combinaisons année × zone × mode absentes | Laissées absentes (zéro et non publié indiscernables) | — |

### Contrôles de cohérence (bloquants au-delà de 0,5 %)

- **Dans le fichier annuel** : types = total, 12 mois = annuel, marchandises = total, marchandises + CONF = type.
- **Entre fichiers** (`quality_cross.py`, 28 contrôles) : régions + CONF = total national ; types, groupes,
  marchandises d'une zone = total de la zone ; NST regroupées = groupes ; matrice + CONF = total du type ;
  matrice sommée par zone = total de la zone ; flux 11+13+30 d'une région = ses chargements, 11+12+20 = ses
  déchargements ; marchandises + CONF = région × flux ; techniques = total national ; conditionnement 0 =
  conventionnel ; 1 à 4 = combiné. Résultat sur les sources actuelles : tous `ok`, écart 0.

Un contrôle sans aucun groupe comparable est marqué `non_evalue`, jamais `ok`.

### Contrôle de volume (`volume.py`)

Avant toute écriture du silver :

| Contrôle | Règle | Statut si non respectée |
|---|---|---|
| `annees_contigues` | Aucune année manquante au milieu d'une série | échec |
| `combinaisons_stables` | Une zone, un type, une marchandise… présents une année ne disparaissent pas l'année suivante (exceptions : dernière année mensuelle partielle, lignes `CONF`, technique comparée sur CONV/COMBINE, multimodal) | échec |
| `table_presente`, `annees_conservees`, `lignes_non_diminuees` | Par rapport au profil de la **dernière exécution réussie** (dans son manifeste) | échec |
| `totaux_passes_stables` | Total publié d'une année passée révisé de plus de 0,5 % | alerte (journalisée) |
| `nouvelles_annees`, `nouvelle_table` | Information | info |

Un échec arrête le pipeline : le silver et l'entrepôt précédents restent en place. Dans l'entrepôt,
dbt revérifie le volume (`row_count_matches` : autant de lignes que dans le staging, `years_contiguous`).

## Entrepôt PostgreSQL construit avec dbt

Le projet dbt est dans `dbt/` (dbt-core 1.10.15 + dbt-postgres 1.10.0, installés dans un environnement
séparé de l'image : `/opt/dbt_venv`, versions figées dans `requirements-dbt.txt`).

1. `staging.py` charge les 19 tables silver telles quelles dans le schéma `staging` (COPY, une transaction).
2. `dbt build` crée seeds, dimensions, faits et marts, et lance les tests, dans **`dwh__next`** et
   **`marts__next`** (`macros/generate_schema_name.sql`). Un test en échec arrête la suite.
3. Si tout est passé, `dbt_runner.swap_schemas` remplace `dwh` et `marts` en **une transaction** :
   Power BI et l'agent voient l'ancien entrepôt complet puis le nouveau, jamais un état intermédiaire.
   En cas d'échec, l'entrepôt en place n'est pas touché (les schémas `__next` restent pour diagnostic).

| Dossier dbt | Contenu |
|---|---|
| `seeds/` | Référentiels versionnés : zones, sens des types de trafic, types de flux, groupes NST et correspondance NST → groupe, techniques, conditionnements, modes, qualités |
| `models/staging/` | Vues éphémères qui empilent les niveaux d'une source (aucun objet créé) |
| `models/dwh/` | 12 dimensions et 7 tables de faits (`schema.yml` : descriptions et tests) |
| `models/marts/transport/`, `performance/` | 16 data marts |
| `macros/` | Contraintes (clés primaires, étrangères, uniques), mesures, tests génériques |
| `tests/` | Tests singuliers (six sources présentes, matrice compatible avec les types) |

### Modèle en étoile (schéma `dwh`)

| Table de faits | Lignes | Grain | Dimensions |
|---|---|---|---|
| `fait_transport` | 3 020 | niveau × temps × flux × NST × RID | temps, flux, marchandise, matière dangereuse, mode, source |
| `fait_region` | 10 584 | niveau × temps × sens × zone × type × groupe × NST | temps, zone, flux, groupe, marchandise, source |
| `fait_flux_od` | 3 650 | temps × zone d'origine × zone de destination × type | temps, zone (×2), flux |
| `fait_region_flux` | 14 107 | niveau × temps × région × type de flux × NST | temps, zone, type de flux, marchandise |
| `fait_technique` | 27 | temps × technique | temps, technique |
| `fait_conditionnement` | 30 | temps × conditionnement | temps, conditionnement |
| `fait_mode_region` | 647 | temps × zone × mode | temps, zone, mode |

Dimensions : `dim_temps` (430), `dim_flux` (5), `dim_marchandise` (22, avec son groupe), `dim_groupe_marchandise`,
`dim_matiere_dangereuse`, `dim_zone` (44), `dim_type_flux_region`, `dim_technique`, `dim_conditionnement`,
`dim_mode` (3), `dim_qualite`, `dim_source` (6). Les niveaux agrégés pointent vers le membre `TOUS`.
**Une requête sur une table de faits à plusieurs niveaux filtre toujours `niveau_agregation`.**

`fait_mode_region` vient d'une autre source que les fichiers du SDES ; sa mesure ferroviaire n'est pas
la même (3 valeurs égales sur 117) : ne jamais l'additionner aux autres faits.

Contraintes PostgreSQL posées par post-hook : clé primaire et clés étrangères sur chaque table, contrainte
d'unicité du grain. Index : clés étrangères, `(niveau_agregation, temps_id)`, grain unique de chaque mart.
Les descriptions des modèles deviennent des commentaires PostgreSQL (`persist_docs`).

### Tests

```bash
docker compose run --rm python python -m pytest                       # tous
docker compose run --rm python python -m pytest -m "not integration"  # sans base de données
```

96 tests Python dans `tests/` (plus les 118 tests dbt lancés à chaque construction de l'entrepôt) :

| Fichier | Règles testées |
|---|---|
| `test_bronze.py` | Fidélité au texte brut, idempotence, nouvelle partition si la source change, refus d'une structure inattendue, une partition et un séparateur par source |
| `test_silver_transform.py` | Fichier annuel : valeurs invalides, mois, combinaisons inconnues, doublons refusés ; découpage sans perte |
| `test_missing_values.py` | Arrondi qui conserve la somme, zéros déduits, répartition mensuelle, refus si backtest > 5 %, agrégat confidentiel exact, valeurs publiées intactes |
| `test_silver_regional.py` | Zones harmonisées, zéros structurels, croisement origine/destination (récupération, conflit), agrégat confidentiel exact ou non créé, table NST → groupe |
| `test_silver_technique_modes.py` | Technique / conditionnement, UTI sans objet, codes inconnus ; multimodal : format, absences non comblées |
| `test_quality.py`, `test_quality_cross.py` | Contrôles d'additivité et entre fichiers : tolérance, secret couvert par `CONF`, contrôle vide jamais « ok » |
| `test_volume.py` | Années contiguës, combinaisons stables (et exceptions), comparaison à l'exécution précédente |
| `test_dq_metrics.py` | Calcul des indicateurs, réconciliation source ↔ silver |
| `test_reproducibility.py` | Silver identique octet par octet, manifeste complet, journal, reprise par run_id, volume comparé à l'exécution précédente |
| `test_warehouse_unit.py` | Types du staging, connexion dbt, résultats dbt → indicateurs, projet dbt complet |
| `test_integration.py` | Résultats connus sur les six CSV réels ; staging + dbt + publication + meta sur une vraie base |

Les tests qui ont besoin des six CSV réels sont ignorés s'ils manquent. Ceux marqués `integration` qui
ont besoin de PostgreSQL utilisent la base `rail_data_test` (créée par `init-db.sh`) et dbt (`DBT_EXECUTABLE`).

## Dater les données dans PostgreSQL

Les faits portent `source_id` (fichier source) et `source_ligne` (sa ligne dans le CSV) :

```sql
SELECT f.*, s.source_fichier, s.premiere_ingestion
FROM dwh.fait_transport f
JOIN dwh.dim_source s USING (source_id)
WHERE f.niveau_agregation = 'annuel_par_type';
```

L'historique complet des ingestions est dans `meta.ingestion_log`. Ne joignez pas les faits dessus :
il a plusieurs lignes par fichier et dupliquerait les données.

## Organisation du code
| Fichier | Rôle |
|---|---|
| `dags/rail_freight_ingest.py` | DAG Airflow (une tâche par étape, reliées par le run_id) |
| `src/rail_pipeline/sources.py` | Les six sources : motif de fichier, séparateur, colonnes, clé |
| `src/rail_pipeline/bronze.py` | Ingestion brute, empreinte, journal d'ingestion |
| `src/rail_pipeline/geo.py` | Harmonisation des zones entre sources |
| `src/rail_pipeline/silver_transform.py`, `missing_values.py` | Fichier annuel : typage, découpage, valeurs manquantes |
| `src/rail_pipeline/silver_regional.py` | Fichiers par origine, destination, type de flux |
| `src/rail_pipeline/silver_technique.py`, `silver_modes.py` | Conventionnel / combiné ; multimodal |
| `src/rail_pipeline/quality.py`, `quality_cross.py` | Contrôles d'additivité et entre fichiers, rapport qualité |
| `src/rail_pipeline/volume.py` | Contrôle de volume |
| `src/rail_pipeline/silver.py` | Enchaîne tout le silver |
| `src/rail_pipeline/staging.py` | Chargement du silver dans le schéma staging |
| `src/rail_pipeline/dbt_runner.py` | Lancement de dbt, lecture des résultats, échange atomique des schémas |
| `src/rail_pipeline/meta.py`, `sql/meta/` | Schéma meta : exécutions, indicateurs, vue avant/après |
| `src/rail_pipeline/dq_metrics.py` | Indicateurs qualité par étape |
| `src/rail_pipeline/run_context.py` | Journal, manifeste, run_id, empreinte du code |
| `src/rail_pipeline/pipeline.py` | Étapes journalisées et mesurées |
| `src/rail_pipeline/storage.py` | Emplacements et lecture/écriture Parquet |
| `dbt/` | Projet dbt : seeds, modèles staging / dwh / marts, macros, tests |
| `src/scripts/` | Scripts en ligne de commande |
| `tests/` | Tests unitaires et d'intégration |

`src/` et `dbt/` sont montés dans les conteneurs : modifier le code ne demande pas de reconstruire l'image
(seuls les changements de `requirements*.txt` ou du `Dockerfile` en demandent un).

## Commandes utiles
```bash
docker compose ps                    # état des services
docker compose logs -f airflow-scheduler
docker compose down                  # arrêt (données PostgreSQL conservées)
docker compose down -v               # arrêt + SUPPRESSION des données PostgreSQL
docker compose up -d --build         # après modification de requirements.txt ou requirements-dbt.txt
```

## Ajouter une dépendance Python
1. Ajoutez le paquet dans `requirements.txt` (avec sa version s'il n'est pas dans les contraintes d'Airflow).
2. `docker compose up -d --build`

## Notes
- `docker/postgres/init-db.sh` ne s'exécute qu'à la **première** création du volume. Si votre base existe
  déjà, créez la base de test à la main :
  `docker compose exec postgres psql -U postgres -c "CREATE DATABASE rail_data_test OWNER rail;"`
- Évitez les caractères spéciaux (`' " @ : / # %`) dans les mots de passe.
- Ne commitez jamais `.env`. `dbt/profiles.yml` ne contient aucun mot de passe (variables d'environnement).
- L'ancien schéma `gold` (modèle construit en Python avant dbt) est supprimé à la première publication de
  l'entrepôt dbt. Les tableaux Power BI pointent désormais vers `dwh` et `marts`.
