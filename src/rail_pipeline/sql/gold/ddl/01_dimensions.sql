-- Dimensions du modèle en étoile. Chaque dimension (sauf temps, mode et source) a un membre « Tous »
-- (id 0) vers lequel pointent les faits des niveaux agrégés.

CREATE TABLE gold.dim_temps (
    temps_id      integer  PRIMARY KEY,                -- AAAAMM ; AAAA00 pour une année
    granularite   text     NOT NULL CHECK (granularite IN ('annee', 'mois')),
    annee         smallint NOT NULL CHECK (annee BETWEEN 1900 AND 2100),
    semestre      smallint CHECK (semestre BETWEEN 1 AND 2),
    trimestre     smallint CHECK (trimestre BETWEEN 1 AND 4),
    mois          smallint CHECK (mois BETWEEN 1 AND 12),
    mois_libelle  text,
    date_debut    date     NOT NULL,
    date_fin      date     NOT NULL,
    nb_jours      smallint NOT NULL CHECK (nb_jours BETWEEN 28 AND 366),
    decennie      smallint NOT NULL,
    libelle       text     NOT NULL,
    CONSTRAINT dim_temps_granularite CHECK ((granularite = 'annee') = (mois IS NULL)),
    CONSTRAINT dim_temps_cle         CHECK (temps_id = annee * 100 + COALESCE(mois, 0)),
    CONSTRAINT dim_temps_dates       CHECK (date_fin >= date_debut AND date_fin - date_debut + 1 = nb_jours),
    CONSTRAINT dim_temps_trimestre   CHECK (mois IS NULL OR trimestre = (mois - 1) / 3 + 1)
);
COMMENT ON TABLE gold.dim_temps IS 'Calendrier : une ligne par année et par mois présents dans les faits';

CREATE TABLE gold.dim_flux (
    flux_id            smallint PRIMARY KEY,
    flux_code          text     NOT NULL UNIQUE,         -- code de la source (TYPE_CODE) ; TOUS pour le membre 0
    flux_libelle       text     NOT NULL,
    origine            text     NOT NULL,
    destination        text     NOT NULL,
    perimetre          text     NOT NULL,
    sens               text     NOT NULL,
    est_international  boolean,
    est_membre_tous    boolean  NOT NULL,
    CONSTRAINT dim_flux_tous CHECK (est_membre_tous = (flux_id = 0))
);
COMMENT ON TABLE gold.dim_flux IS 'Type de trafic et son sens : origine et destination (territoire national ou étranger)';

CREATE TABLE gold.dim_marchandise (
    marchandise_id            smallint PRIMARY KEY,
    nst_code                  text     NOT NULL UNIQUE,  -- division NST 2007 ; CONF = cellules confidentielles agrégées
    nst_libelle               text     NOT NULL,
    nomenclature              text     NOT NULL,
    est_agregat_confidentiel  boolean  NOT NULL,
    est_membre_tous           boolean  NOT NULL,
    CONSTRAINT dim_marchandise_tous CHECK (est_membre_tous = (marchandise_id = 0))
);
COMMENT ON TABLE gold.dim_marchandise IS 'Groupes de marchandises NST 2007, plus CONF (confidentiel agrégé) et le membre Toutes';

CREATE TABLE gold.dim_matiere_dangereuse (
    rid_id           smallint PRIMARY KEY,
    rid_code         text     NOT NULL UNIQUE,           -- classe RID ; TOUS pour le membre 0
    rid_libelle      text     NOT NULL,
    est_membre_tous  boolean  NOT NULL,
    CONSTRAINT dim_matiere_dangereuse_tous CHECK (est_membre_tous = (rid_id = 0))
);
COMMENT ON TABLE gold.dim_matiere_dangereuse IS 'Classes de matières dangereuses (RID)';

CREATE TABLE gold.dim_mode (
    mode_id       smallint PRIMARY KEY,
    mode_code     text     NOT NULL UNIQUE,
    mode_libelle  text     NOT NULL,
    categorie     text     NOT NULL
);
COMMENT ON TABLE gold.dim_mode IS 'Mode de transport. La source ne couvre que le ferroviaire ; d''autres modes s''ajoutent ici';

CREATE TABLE gold.dim_source (
    source_id           smallint PRIMARY KEY,
    source_sha256       char(64) NOT NULL UNIQUE,
    source_fichier      text,
    nb_lignes_source    integer  CHECK (nb_lignes_source > 0),
    premiere_ingestion  timestamptz
);
COMMENT ON TABLE gold.dim_source IS 'Fichier source dont proviennent les faits (traçabilité)';
