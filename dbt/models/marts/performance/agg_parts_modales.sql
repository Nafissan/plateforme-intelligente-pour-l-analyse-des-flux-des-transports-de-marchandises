{{ config(indexes=[{'columns': ['annee', 'zone_code'], 'unique': true}]) }}
-- Parts modales du transport de marchandises (t-km) par région d'origine, 2011-2024, d'après le fichier
-- multimodal. Une ligne absente dans la source n'est pas un zéro : modes_publies dit combien de modes
-- sont connus, et les parts portent sur ces modes seulement. Le ferroviaire de ce fichier ne se compare
-- pas aux fichiers du SDES (mesure différente).
with p as (
    select t.annee, f.zone_code,
           max(f.tkm) filter (where mode_code = 'FER') as tkm_ferroviaire,
           max(f.tkm) filter (where mode_code = 'FLU') as tkm_fluvial,
           max(f.tkm) filter (where mode_code = 'ROU') as tkm_routier,
           count(*) as modes_publies
    from {{ ref('fait_mode_region') }} f
    join {{ ref('dim_temps') }} t using (temps_id)
    group by t.annee, f.zone_code
)
select
    p.annee, p.zone_code, z.zone_libelle, z.type_zone, p.modes_publies,
    tkm_ferroviaire, tkm_fluvial, tkm_routier,
    coalesce(tkm_ferroviaire, 0) + coalesce(tkm_fluvial, 0) + coalesce(tkm_routier, 0)        as tkm_modes_publies,
    {{ pct('tkm_ferroviaire', 'coalesce(tkm_ferroviaire, 0) + coalesce(tkm_fluvial, 0) + coalesce(tkm_routier, 0)') }} as part_ferroviaire_pct,
    {{ pct('tkm_fluvial', 'coalesce(tkm_ferroviaire, 0) + coalesce(tkm_fluvial, 0) + coalesce(tkm_routier, 0)') }}     as part_fluvial_pct,
    {{ pct('tkm_routier', 'coalesce(tkm_ferroviaire, 0) + coalesce(tkm_fluvial, 0) + coalesce(tkm_routier, 0)') }}     as part_routier_pct
from p join {{ ref('dim_zone') }} z using (zone_code)
