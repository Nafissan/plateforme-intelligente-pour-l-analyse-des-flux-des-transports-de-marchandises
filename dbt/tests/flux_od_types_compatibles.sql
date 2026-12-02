-- Matrice des flux : chaque type de trafic est compatible avec ses zones (pas de trajet « intérieur »
-- vers l'étranger...). Les zéros structurels ont été retirés au silver ; ce test le revérifie.
with f as (
    select f.*, o.est_france as orig_fr, d.est_france as dest_fr
    from {{ ref('fait_flux_od') }} f
    join {{ ref('dim_zone') }} o on o.zone_code = f.zone_orig_code
    join {{ ref('dim_zone') }} d on d.zone_code = f.zone_dest_code
    where f.zone_orig_code <> 'CONF'
)
select * from f
where not case flux_code
    when '1' then orig_fr and dest_fr
    when '2' then not orig_fr and dest_fr
    when '3' then orig_fr and not dest_fr
    when '4' then not orig_fr and not dest_fr
end
