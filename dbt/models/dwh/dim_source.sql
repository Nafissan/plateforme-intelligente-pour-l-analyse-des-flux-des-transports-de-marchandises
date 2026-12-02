{{ config(post_hook=["{{ primary_key(['source_id']) }}"]) }}
select source_id, source_titre, producteur, source_sha256, source_fichier, nb_lignes_source::integer as nb_lignes_source,
       premiere_ingestion::timestamptz as premiere_ingestion
from {{ source('staging', 'sources') }}
