-- Contrôle de volume : les six sources attendues alimentent l'entrepôt.
select expected.source_id
from (values ('rail_annuel'), ('rail_origine'), ('rail_destination'), ('rail_flux_region'),
             ('rail_technique'), ('tkm_modes')) as expected(source_id)
left join {{ ref('dim_source') }} s using (source_id)
where s.source_id is null
