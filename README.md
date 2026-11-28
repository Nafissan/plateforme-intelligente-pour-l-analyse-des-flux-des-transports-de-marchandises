# Pipeline fret ferroviaire : Airflow + PostgreSQL + Parquet (Docker)

```
data/raw/*.csv ─► BRONZE ─────────► SILVER ───────────────────────► GOLD (PostgreSQL)
 (versionné)      copie brute,       typé, découpé, valeurs           schéma en étoile contraint
                  empreinte, date    manquantes traitées, contrôlé    + agrégats d'analyse indexés
                  (Parquet)          (Parquet)                        + schéma meta (traçabilité)

À chaque étape : journal, manifeste d'exécution, indicateurs qualité avant/après.
Orchestré par Airflow, ou lancé à la main via le conteneur Python.
```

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
# 2. Le CSV brut doit se trouver dans data/raw/ (déjà là s'il est versionné)
# 3. Construire et démarrer
docker compose up -d --build
```

Le premier démarrage prend quelques minutes (construction de l'image, initialisation de la base).

## Accès
| Service | Adresse |
|---|---|
| Airflow | http://localhost:8080 (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`) |
| PostgreSQL | `localhost:5432`, base `rail_data`, utilisateur `rail`, schémas `gold` et `meta` |

## Lancer le pipeline

**Avec Airflow** : activez puis déclenchez le DAG `rail_freight_ingest`
(tâches bronze → silver → gold → finalize).

**Sans Airflow, avec le conteneur Python** :

```bash
docker compose run --rm python python src/scripts/run_pipeline.py          # tout, PostgreSQL compris
docker compose run --rm python python src/scripts/run_pipeline.py --no-db  # bronze + silver seulement
docker compose run --rm python python src/scripts/bronze_ingest.py         # étape bronze seule
docker compose run --rm python python src/scripts/silver_build.py          # étape silver seule
docker compose run --rm python python src/scripts/verify_reproducibility.py
docker compose run --rm python python -m pytest                            # tests
```

## Couche bronze : copie fidèle de la source

`data/bronze/rail_freight/source=<empreinte>/data.parquet`

- Toutes les cellules restent du **texte**, exactement comme dans le CSV (`nd`, `secret`, vides, `01`).
- Chaque ligne porte `_row_number`, `_source_file`, `_source_sha256` et `_ingested_at` (UTC).
- **Idempotente** : un fichier déjà ingéré (même empreinte) n'est pas réécrit ; `--force` pour le réécrire.
  Un fichier modifié crée une nouvelle partition, l'historique est conservé.
- Chaque exécution est journalisée dans `data/bronze/rail_freight/_ingestion_log.csv`.
- Une source qui change de structure (colonne renommée, autre séparateur, autre encodage) est refusée.

## Couche silver : données nettoyées et complétées

`data/silver/rail_freight/*.parquet` + `_quality_report.json`

### Tables

Le CSV empile six niveaux d'agrégation qui se recoupent : additionner toutes ses lignes compterait
plusieurs fois le même trafic. Le silver les sépare et retire les libellés vers des dimensions.

| Table | Lignes | Clés | Contenu |
|---|---|---|---|
| `total_annuel` | 46 | annee | Total national, 1980-2025 |
| `annuel_par_type` | 184 | annee, type_code | Par type de trafic |
| `mensuel_par_type` | 1 536 | annee, mois, type_code | Par type et par mois, 1994-2025 |
| `annuel_par_marchandise` | 360 | annee, nst_2_code | Par groupe NST, 2008-2025 |
| `annuel_type_marchandise` | 840 | annee, type_code, nst_2_code | Type × NST, 2016-2025 (dont 40 lignes `CONF`) |
| `annuel_matieres_dangereuses` | 54 | annee, rid_code | Par classe RID, 2017-2025 |
| `dim_type_trafic` | 4 | type_code | National, International entrant, sortant, Transit |
| `dim_marchandise_nst` | 21 | nst_2_code | 20 groupes NST + `CONF` (confidentiel agrégé) |
| `dim_rid` | 6 | rid_code | Classes de matières dangereuses |

### Trois colonnes par mesure

| Colonne | Contenu |
|---|---|
| `tonnes` | Valeur **publiée** par la source, jamais modifiée (NULL si absente) |
| `tonnes_complete` | Valeur publiée, ou complétée de façon justifiée (voir ci-dessous) |
| `tonnes_qualite` | Origine : `observee`, `deduite`, `estimee`, `agregat_confidentiel`, `non_disponible`, `confidentielle`, `non_publiee` |

Pour une analyse stricte, utilisez `tonnes` ; pour des séries complètes, `tonnes_complete`
en signalant `tonnes_qualite = 'estimee'`. Idem pour `tkm` et `trainskm`.

### Traitement des valeurs manquantes

Chaque méthode d'estimation est **testée par backtest** à chaque exécution, sur les années où la vraie
valeur est connue ; elle n'est appliquée que si l'erreur reste sous 5 % (`MAX_BACKTEST_WAPE`).

| Valeurs | Traitement | Justification | Qualité |
|---|---|---|---|
| Tonnes par marchandise `nd` avec tkm = 0 (13) | 0 | Sans distance parcourue, pas de tonnage | `deduite` |
| Tonnes mensuelles 1994-2013 (960) | Annuel du type réparti au prorata des tkm mensuels | Backtest 2014-2025 : 2,2 % d'erreur ; somme annuelle exacte | `estimee` |
| Trains-km mensuels 2014-2018 (240) | Même méthode | Backtest 2019-2025 : 2,4 % d'erreur ; somme annuelle exacte | `estimee` |
| Cellules `secret` type × NST (316) | Valeur individuelle laissée NULL ; leur **somme** ajoutée en ligne `CONF` par type-année (40) | Somme exacte (annuel - publié) ; au moins 2 secrets par groupe, donc aucune valeur individuelle déductible | `agregat_confidentiel` |
| Trains-km par type 1980-2013 (136) | Non estimés | Backtest : 4 à 9 % d'erreur, jusqu'à 18 % | `non_disponible` |
| Tonnes par marchandise 2008-2015 (147) | Non estimées : utiliser les tkm | Backtest : 9 à 20 % d'erreur | `non_disponible` |
| Trains-km mensuels avant 2014 (960) | Non estimés | L'annuel du type n'existe pas | `non_publiee` |

### Contrôles de cohérence

Après traitement, le pipeline vérifie les égalités entre tables (types = total, 12 mois = annuel,
marchandises = total, marchandises + CONF = annuel par type), avec une tolérance de 0,5 %.
Les écarts réels de la source sont des arrondis (au plus 0,09 %). Un écart au-delà arrête le pipeline ;
un contrôle sans aucun groupe comparable est marqué `non_evalue`, jamais `ok`.

## Couche gold : modèle en étoile et agrégats, dans PostgreSQL

Le schéma `gold` est reconstruit **en une seule transaction**. Les étapes s'enchaînent ainsi :

1. le DDL crée les tables (`sql/gold/ddl/`) ;
2. COPY charge les dimensions, puis les faits ;
3. les index sont créés ;
4. les agrégats (`sql/gold/agg/`) sont construits ;
5. `ANALYZE` met à jour les statistiques ;
6. les contrôles de cohérence avec le silver s'exécutent.

Un échec à n'importe quelle étape annule tout : le gold précédent reste intact, et un lecteur ne voit
jamais un état partiel ou incohérent.

### Dimensions

| Dimension | Lignes | Contenu |
|---|---|---|
| `dim_temps` | 430 | Une ligne par année (clé AAAA00) et par mois (clé AAAAMM) : semestre, trimestre, dates de début et de fin, nombre de jours, décennie |
| `dim_flux` | 5 | Type de trafic et son sens : **origine** et **destination** (territoire national ou étranger), périmètre (intérieur, échanges internationaux, transit), sens (interne, importation, exportation, transit), plus le membre « Tous flux » |
| `dim_marchandise` | 22 | 20 divisions NST 2007, `CONF` (cellules confidentielles agrégées), « Toutes marchandises » |
| `dim_matiere_dangereuse` | 7 | 6 classes RID, plus « Toutes marchandises » |
| `dim_mode` | 1 | Ferroviaire : la source ne couvre pas d'autre mode. D'autres modes s'y ajoutent sans changer le modèle |
| `dim_source` | 1 | Fichier source (empreinte, nom, date de première ingestion) |

La source n'a pas de géographie plus fine que le type de trafic. L'axe origine/destination se déduit
donc du sens du flux (`FLUX` dans `gold_model.py`). Si un code change de sens dans une future source,
le chargement s'arrête au lieu de mal classer les données.

### Table de faits

`fait_transport` (3 020 lignes) porte tous les niveaux d'agrégation publiés par la source. Les niveaux
agrégés pointent vers le membre « Tous » (id 0) des dimensions qu'ils ne détaillent pas.
**Une requête sur `fait_transport` doit toujours filtrer `niveau_agregation`** : additionner deux niveaux
compterait le même trafic plusieurs fois. Les agrégats ci-dessous le font pour vous.

Chaque mesure a trois colonnes : `tonnes` (à utiliser), `tonnes_publie` (publiée, jamais modifiée) et
`tonnes_qualite` (origine). Il en va de même pour `tkm` et `trainskm`.

Les règles du pipeline sont **imposées par PostgreSQL**, qui refuse toute ligne qui les viole :

| Contrainte | Règle |
|---|---|
| Clé primaire, 6 clés étrangères | Pas de doublon, pas de code sans dimension |
| `fait_transport_grain` (UNIQUE) | Une seule ligne par combinaison temps × flux × marchandise × matière dangereuse × mode |
| `fait_transport_niveau` | Chaque niveau détaille exactement ses dimensions (ex. `total_annuel` : année, et « Tous » partout ailleurs) |
| `fait_transport_publie_intact` | Une valeur publiée n'est jamais modifiée |
| `fait_transport_publie_observee` | Une valeur publiée existe si et seulement si la qualité est `observee` |
| `fait_transport_absence_justifiee` | Une valeur manque si et seulement si sa qualité dit pourquoi |
| `CHECK (… >= 0)` | Aucune valeur négative |

### Index

Les index sont créés après le chargement, ce qui est plus rapide que de les maintenir ligne à ligne.
PostgreSQL indexe automatiquement les clés primaires et les contraintes UNIQUE, mais pas les clés étrangères :

- un index sur chaque clé étrangère des faits (jointures vers les dimensions) ;
- un index composite `(niveau_agregation, temps_id)`, pour l'accès le plus courant : un niveau sur une période ;
- un index partiel sur les valeurs non observées (pour exclure ou isoler les estimations) ;
- un index unique sur le grain de chaque agrégat.

### Agrégats prêts pour l'analyse

Ce sont des vues matérialisées indexées. Elles sélectionnent le bon niveau et calculent les indicateurs
une seule fois. Une somme n'est jamais partielle : si une valeur manque pour un des flux ou des mois,
le total vaut NULL plutôt qu'un chiffre trompeur.

| Agrégat | Axe | Lignes | Indicateurs |
|---|---|---|---|
| `agg_periode_annuelle` | Période | 46 | Volumes, distance moyenne, charge par train, indice tkm (base 100 = 2019), variations annuelles |
| `agg_periode_trimestrielle` | Période | 128 | Trimestres complets dérivés des mois, glissement annuel |
| `agg_periode_mensuelle` | Période | 384 | Total national mensuel, indice saisonnier, glissement annuel, signal des valeurs estimées |
| `agg_origine_destination` | Origine/destination | 184 | Par flux et par année : parts, distance, charge par train |
| `agg_origine_destination_mensuelle` | Origine/destination | 1 536 | Par flux et par mois, saisonnalité propre à chaque flux |
| `agg_echanges_internationaux` | Origine/destination | 46 | Importations, exportations, transit, solde (export − import), taux de couverture, part de l'international |
| `agg_marchandise` | Marchandise | 360 | Par groupe NST : parts, rang, distance moyenne |
| `agg_marchandise_origine_destination` | Marchandise × flux | 840 | Part de chaque marchandise dans chaque flux (somme 100 % grâce à `CONF`) |
| `agg_mode` | Mode | 46 | Volumes et part modale (100 % ferroviaire aujourd'hui) |
| `agg_matieres_dangereuses` | Matières dangereuses | 54 | Par classe RID : volumes, part du trafic total |

L'année de base de l'indice (2019) se change dans `agg/01_agg_periode_annuelle.sql`. Exemple de requête :

```sql
SELECT annee, origine, destination, tkm, part_tkm_pct
FROM gold.agg_origine_destination
WHERE annee >= 2020
ORDER BY annee, flux_id;
```

### Contrôles de cohérence gold ↔ silver

Ces 22 contrôles s'exécutent dans la transaction de chargement. Ils lisent la base par SQL et comparent
au silver, indépendamment du code de chargement :

| Groupe | Contrôles |
|---|---|
| Faits | Lignes, sommes des valeurs utilisées et publiées, nombre de valeurs par qualité : égalité exacte, niveau par niveau |
| Dimensions | Chaque code du silver est présent, avec le même libellé, plus un seul membre « Tous » |
| Agrégats | Chaque agrégat est égal au silver (année, flux, marchandise, classe RID…) ; les parts somment à 100 % ; 4 trimestres = 12 mois ; 12 mois nationaux = total annuel (tolérance des arrondis de la source) |

Un écart arrête le chargement et l'annule. Un contrôle sans donnée à comparer est signalé sans bloquer.
Les résultats sont journalisés et enregistrés dans les indicateurs qualité (`controle_ok`, `taux_controles_ok`).

## Journalisation et reproductibilité

Chaque exécution a un identifiant (`run_id`, celui d'Airflow sous Airflow) et produit :

| Fichier | Contenu |
|---|---|
| `logs/pipeline/<run_id>.log` | Journal horodaté UTC : début, fin et durée de chaque étape, traitements, contrôles, erreurs |
| `data/runs/<run_id>/manifest.json` | Statut, étapes, empreinte du code (`code_sha256`), empreinte de la source, versions de Python et des bibliothèques, paramètres, empreinte de chaque fichier silver |
| `data/runs/<run_id>/dq_metrics.parquet` | Indicateurs qualité de chaque étape |
| `data/runs/<run_id>/dq_avant_apres.csv` | Tableau avant/après |

Ces informations sont aussi dans PostgreSQL : `meta.pipeline_runs` (une ligne par exécution, succès
ou échec) et `meta.dq_metrics`.

**Garanties :**
- Python et Airflow sont figés par l'image (`apache/airflow:2.10.5-python3.11`) ; les paquets par le
  fichier de contraintes officiel d'Airflow (voir `Dockerfile`).
- Le CSV brut est la source de vérité. Le **silver est déterministe** : même source + même code +
  mêmes versions = fichiers identiques octet par octet. Le **gold** en est le reflet exact.
- Le **bronze porte la date d'ingestion** (c'est son rôle) : il diffère par cette date, pas par les données.
- `verify_reproducibility.py` le vérifie : il reconstruit le silver d'une exécution passée dans un dossier
  temporaire et compare les empreintes (code de sortie 1 si une seule diffère). Utilisable en CI.

## Indicateurs qualité avant/après chaque étape

Mesurés aux étapes `source`, `bronze`, `silver_transform`, `silver_valeurs_manquantes` et `gold`,
avec les mêmes noms pour comparer directement :

| Dimension | Indicateurs |
|---|---|
| Volume | `nb_lignes` |
| Complétude | `taux_completude`, `nb_manquantes`, `nb_sans_objet` (par mesure) |
| Validité | `nb_valeurs_invalides` (non numérique, négatif) |
| Unicité | `nb_doublons_cle` |
| Origine | `nb_nd`, `nb_secret`, `nb_vide`, `nb_deduites`, `nb_estimees`, `nb_agregats_confidentiels` |
| Cohérence | `ecart_relatif_max` de chaque contrôle d'additivité |
| Exactitude | `backtest_wape` de chaque estimation |
| Fidélité | `taux_cellules_identiques` (bronze vs source), `taux_lignes_identiques` (gold vs silver) |

Résultat sur la source actuelle (synthèse toutes tables) :

| Indicateur | source | bronze | silver_transform | silver_valeurs_manquantes | gold |
|---|---|---|---|---|---|
| nb_lignes | 2 980 | 2 980 | 2 980 | 3 020 (+40 `CONF`) | 3 020 |
| taux_completude (tonnes) | 51,8 % | 51,8 % | 51,8 % | 84,7 % | 84,7 % |
| taux_completude (tkm) | 89,4 % | 89,4 % | 89,4 % | 89,5 % | 89,5 % |
| nb_manquantes (trainskm) | 2 550 | 2 550 | 1 336 (+1 214 sans objet) | 1 096 | 1 096 |
| nb_nd (tonnes) | 1 120 | 1 120 | 1 120 | 147 | |

Dans le silver, `taux_completude` porte sur les cellules où la mesure existe ; `nb_sans_objet` compte
les cellules retirées parce que la mesure n'existe pas à ce niveau (trains-km par marchandise, par exemple),
et les 40 lignes `CONF`, qui n'ont pas de trains-km.

Requête dans PostgreSQL :

```sql
SELECT * FROM meta.v_dq_avant_apres
WHERE run_id = (SELECT run_id FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 1)
ORDER BY dimension, metric, mesure;
```

## Tests

```bash
docker compose run --rm python python -m pytest                     # tous
docker compose run --rm python python -m pytest -m "not integration"  # unitaires seulement
```

76 tests, dans `tests/` :

| Fichier | Règles testées |
|---|---|
| `test_bronze.py` | Fidélité au texte brut, idempotence, nouvelle partition si la source change, refus d'une colonne renommée, d'un autre séparateur, d'un encodage non UTF-8 |
| `test_silver_transform.py` | Valeurs invalides refusées, mois et années validés, combinaisons de dimensions inconnues et clés en double refusées, libellés, découpage sans perte |
| `test_missing_values.py` | Arrondi qui conserve la somme, zéros déduits, répartition mensuelle exacte, refus si backtest > 5 %, agrégat confidentiel exact, valeurs publiées jamais modifiées |
| `test_quality.py` | Contrôles d'additivité : échec au-delà de la tolérance, contrôle vide jamais « ok », détection d'une estimation corrompue |
| `test_dq_metrics.py` | Calcul des indicateurs, réconciliation source ↔ silver (rien n'est perdu ni créé au découpage) |
| `test_reproducibility.py` | Silver identique octet par octet, manifeste complet, journal, échec inscrit, reprise par run_id |
| `test_gold.py` | Modèle en étoile (grain unique, membres « Tous », origine/destination, calendrier, déterminisme) ; sur PostgreSQL : chaque contrainte refuse une ligne invalide, une incohérence invisible aux contraintes est détectée et annulée, agrégats, pas de somme partielle |
| `test_integration.py` | Résultats connus sur le vrai CSV ; gold et meta sur une vraie base PostgreSQL |

Les tests unitaires utilisent un petit jeu synthétique (`tests/conftest.py`). Les tests marqués
`integration` utilisent la base `rail_data_test`, créée par `init-db.sh` (et le vrai CSV pour
`test_integration.py`) ; ils sont ignorés si l'un ou l'autre manque.

## Dater les données dans PostgreSQL

Chaque fait porte `source_id` (fichier source) et `source_ligne` (sa ligne dans le CSV) :

```sql
SELECT f.*, s.source_fichier, s.premiere_ingestion
FROM gold.fait_transport f
JOIN gold.dim_source s USING (source_id)
WHERE f.niveau_agregation = 'annuel_par_type';
```

L'historique complet des ingestions est dans `meta.ingestion_log`. Ne joignez pas les faits dessus :
il a plusieurs lignes par fichier et dupliquerait les données.

## Organisation du code
| Fichier | Rôle |
|---|---|
| `dags/rail_freight_ingest.py` | DAG Airflow (une tâche par étape, reliées par le run_id) |
| `src/rail_pipeline/bronze.py` | Ingestion brute, empreinte, journal d'ingestion |
| `src/rail_pipeline/silver_transform.py` | Typage, validation, découpage, dimensions |
| `src/rail_pipeline/missing_values.py` | Valeurs manquantes |
| `src/rail_pipeline/quality.py` | Contrôles d'additivité, rapport qualité |
| `src/rail_pipeline/silver.py` | Enchaîne transformation, valeurs manquantes, contrôles |
| `src/rail_pipeline/gold_model.py` | Modèle en étoile : dimensions, table de faits, clés (sans base) |
| `src/rail_pipeline/gold.py` | Chargement du gold (DDL, COPY, index, agrégats) et publication dans meta |
| `src/rail_pipeline/gold_checks.py` | Contrôles de cohérence gold ↔ silver |
| `src/rail_pipeline/sql/gold/ddl/` | Création des dimensions, de la table de faits et des index |
| `src/rail_pipeline/sql/gold/agg/` | Agrégats d'analyse (vues matérialisées) |
| `src/rail_pipeline/sql/meta/` | Vue avant/après des indicateurs qualité |
| `src/rail_pipeline/dq_metrics.py` | Indicateurs qualité par étape |
| `src/rail_pipeline/run_context.py` | Journal, manifeste, run_id |
| `src/rail_pipeline/pipeline.py` | Étapes journalisées et mesurées |
| `src/rail_pipeline/storage.py` | Emplacements et lecture/écriture Parquet |
| `src/scripts/` | Scripts en ligne de commande |
| `tests/` | Tests unitaires et d'intégration |

`src/` est monté dans les conteneurs : modifier le code ne demande pas de reconstruire l'image
(seuls les changements de `requirements.txt` ou du `Dockerfile` en demandent un).

## Commandes utiles
```bash
docker compose ps                    # état des services
docker compose logs -f airflow-scheduler
docker compose down                  # arrêt (données PostgreSQL conservées)
docker compose down -v               # arrêt + SUPPRESSION des données PostgreSQL
docker compose up -d --build         # après modification de requirements.txt
```

## Ajouter une dépendance Python
1. Ajoutez le paquet dans `requirements.txt` (avec sa version s'il n'est pas dans les contraintes d'Airflow).
2. `docker compose up -d --build`

## Notes
- `docker/postgres/init-db.sh` ne s'exécute qu'à la **première** création du volume. Si votre base existe
  déjà, créez la base de test à la main :
  `docker compose exec postgres psql -U postgres -c "CREATE DATABASE rail_data_test OWNER rail;"`
- Évitez les caractères spéciaux (`' " @ : / # %`) dans les mots de passe.
- Ne commitez jamais `.env`.
