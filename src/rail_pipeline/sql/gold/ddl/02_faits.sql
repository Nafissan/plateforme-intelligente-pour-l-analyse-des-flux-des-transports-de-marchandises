-- Table de faits : une ligne par valeur publiée (ou complétée) de la source, tous niveaux d'agrégation.
-- Les contraintes encodent les règles du pipeline : PostgreSQL refuse une ligne qui les viole.

CREATE TABLE gold.fait_transport (
    fait_id            bigint   PRIMARY KEY,
    niveau_agregation  text     NOT NULL CHECK (niveau_agregation IN (
                           'total_annuel', 'annuel_par_type', 'mensuel_par_type', 'annuel_par_marchandise',
                           'annuel_type_marchandise', 'annuel_matieres_dangereuses')),
    temps_id           integer  NOT NULL REFERENCES gold.dim_temps (temps_id),
    flux_id            smallint NOT NULL REFERENCES gold.dim_flux (flux_id),
    marchandise_id     smallint NOT NULL REFERENCES gold.dim_marchandise (marchandise_id),
    rid_id             smallint NOT NULL REFERENCES gold.dim_matiere_dangereuse (rid_id),
    mode_id            smallint NOT NULL REFERENCES gold.dim_mode (mode_id),
    source_id          smallint NOT NULL REFERENCES gold.dim_source (source_id),

    -- valeur à utiliser (publiée ou complétée), valeur publiée par la source, origine de la valeur
    tonnes             bigint   CHECK (tonnes >= 0),
    tonnes_publie      bigint,
    tonnes_qualite     text     NOT NULL,
    tkm                bigint   CHECK (tkm >= 0),
    tkm_publie         bigint,
    tkm_qualite        text     NOT NULL,
    trainskm           bigint   CHECK (trainskm >= 0),
    trainskm_publie    bigint,
    trainskm_qualite   text     NOT NULL,

    source_ligne       integer  CHECK (source_ligne > 0),  -- ligne du CSV source ; NULL pour un agrégat confidentiel

    -- grain : une seule ligne par combinaison de dimensions
    CONSTRAINT fait_transport_grain UNIQUE (temps_id, flux_id, marchandise_id, rid_id, mode_id),

    -- chaque niveau détaille exactement ses dimensions et pointe vers « Tous » (0) pour les autres
    CONSTRAINT fait_transport_niveau CHECK (CASE niveau_agregation
        WHEN 'total_annuel'                THEN MOD(temps_id, 100) = 0  AND flux_id = 0  AND marchandise_id = 0  AND rid_id = 0
        WHEN 'annuel_par_type'             THEN MOD(temps_id, 100) = 0  AND flux_id <> 0 AND marchandise_id = 0  AND rid_id = 0
        WHEN 'mensuel_par_type'            THEN MOD(temps_id, 100) <> 0 AND flux_id <> 0 AND marchandise_id = 0  AND rid_id = 0
        WHEN 'annuel_par_marchandise'      THEN MOD(temps_id, 100) = 0  AND flux_id = 0  AND marchandise_id <> 0 AND rid_id = 0
        WHEN 'annuel_type_marchandise'     THEN MOD(temps_id, 100) = 0  AND flux_id <> 0 AND marchandise_id <> 0 AND rid_id = 0
        WHEN 'annuel_matieres_dangereuses' THEN MOD(temps_id, 100) = 0  AND flux_id = 0  AND marchandise_id = 0  AND rid_id <> 0
    END),

    -- qualités connues
    CONSTRAINT fait_transport_qualites CHECK (
        tonnes_qualite   IN ('observee', 'deduite', 'estimee', 'agregat_confidentiel', 'non_disponible', 'confidentielle', 'non_publiee', 'sans_objet')
    AND tkm_qualite      IN ('observee', 'deduite', 'estimee', 'agregat_confidentiel', 'non_disponible', 'confidentielle', 'non_publiee', 'sans_objet')
    AND trainskm_qualite IN ('observee', 'deduite', 'estimee', 'agregat_confidentiel', 'non_disponible', 'confidentielle', 'non_publiee', 'sans_objet')),

    -- une valeur publiée n'est jamais modifiée, et n'existe que si la qualité est « observee »
    CONSTRAINT fait_transport_publie_intact CHECK (
        (tonnes_publie   IS NULL OR tonnes   = tonnes_publie)
    AND (tkm_publie      IS NULL OR tkm      = tkm_publie)
    AND (trainskm_publie IS NULL OR trainskm = trainskm_publie)),
    CONSTRAINT fait_transport_publie_observee CHECK (
        (tonnes_qualite   = 'observee') = (tonnes_publie   IS NOT NULL)
    AND (tkm_qualite      = 'observee') = (tkm_publie      IS NOT NULL)
    AND (trainskm_qualite = 'observee') = (trainskm_publie IS NOT NULL)),

    -- une valeur est absente si et seulement si sa qualité dit pourquoi
    CONSTRAINT fait_transport_absence_justifiee CHECK (
        (tonnes   IS NULL) = (tonnes_qualite   IN ('non_disponible', 'confidentielle', 'non_publiee', 'sans_objet'))
    AND (tkm      IS NULL) = (tkm_qualite      IN ('non_disponible', 'confidentielle', 'non_publiee', 'sans_objet'))
    AND (trainskm IS NULL) = (trainskm_qualite IN ('non_disponible', 'confidentielle', 'non_publiee', 'sans_objet')))
);

COMMENT ON TABLE gold.fait_transport IS
    'Faits de transport, tous niveaux d''agrégation. Toujours filtrer sur niveau_agregation : additionner deux niveaux compte le même trafic plusieurs fois. Les agrégats agg_* le font pour vous.';
COMMENT ON COLUMN gold.fait_transport.niveau_agregation IS 'Niveau publié par la source ; une requête doit en sélectionner un seul';
COMMENT ON COLUMN gold.fait_transport.tonnes IS 'Tonnes à utiliser : publiées, ou complétées (voir tonnes_qualite)';
COMMENT ON COLUMN gold.fait_transport.tonnes_publie IS 'Tonnes publiées par la source, jamais modifiées';
COMMENT ON COLUMN gold.fait_transport.tonnes_qualite IS 'Origine : observee, deduite, estimee, agregat_confidentiel, non_disponible, confidentielle, non_publiee, sans_objet';
COMMENT ON COLUMN gold.fait_transport.tkm IS 'Tonnes-kilomètres à utiliser';
COMMENT ON COLUMN gold.fait_transport.trainskm IS 'Trains-kilomètres à utiliser';
