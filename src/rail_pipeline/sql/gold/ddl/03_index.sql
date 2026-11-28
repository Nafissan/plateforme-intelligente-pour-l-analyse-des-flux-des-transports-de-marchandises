-- Index de la table de faits. Créés après le chargement (plus rapide que de les maintenir ligne à ligne).
-- PostgreSQL indexe automatiquement les clés primaires et les contraintes UNIQUE, pas les clés étrangères.

-- Clés étrangères : jointures vers les dimensions et suppression de membres de dimension
CREATE INDEX fait_transport_temps_idx       ON gold.fait_transport (temps_id);
CREATE INDEX fait_transport_flux_idx        ON gold.fait_transport (flux_id);
CREATE INDEX fait_transport_marchandise_idx ON gold.fait_transport (marchandise_id);
CREATE INDEX fait_transport_rid_idx         ON gold.fait_transport (rid_id);
CREATE INDEX fait_transport_mode_idx        ON gold.fait_transport (mode_id);
CREATE INDEX fait_transport_source_idx      ON gold.fait_transport (source_id);

-- Accès le plus courant : un niveau d'agrégation sur une période
CREATE INDEX fait_transport_niveau_temps_idx ON gold.fait_transport (niveau_agregation, temps_id);

-- Filtre fréquent sur les valeurs complétées (ex. exclure les estimations)
CREATE INDEX fait_transport_tonnes_estimees_idx ON gold.fait_transport (temps_id)
    WHERE tonnes_qualite <> 'observee';

-- Dimensions : recherche par attribut
CREATE INDEX dim_temps_annee_idx ON gold.dim_temps (annee, granularite);
CREATE INDEX dim_flux_od_idx     ON gold.dim_flux (origine, destination);
