{#- Trois colonnes par mesure, mêmes conventions que le silver :
      <m>          valeur à utiliser (publiée, récupérée, déduite, estimée ou agrégat confidentiel)
      <m>_publie   valeur publiée par la source dans cette ligne, jamais modifiée
      <m>_qualite  origine de la valeur (voir dim_qualite)
    Une mesure qui n'existe pas dans la table source est NULL avec la qualité « sans_objet ». -#}
{% macro mesure(m, present=true, type='bigint') -%}
    {%- if present -%}
    {{ m }}_complete::{{ type }} as {{ m }}, {{ m }}::{{ type }} as {{ m }}_publie, {{ m }}_qualite
    {%- else -%}
    null::{{ type }} as {{ m }}, null::{{ type }} as {{ m }}_publie, 'sans_objet'::text as {{ m }}_qualite
    {%- endif -%}
{%- endmacro %}

{#- Somme qui n'est retournée que si toutes les valeurs du groupe sont connues (jamais de somme partielle). -#}
{% macro somme_complete(m) -%}
    case when count(*) = count({{ m }}) then sum({{ m }}) end
{%- endmacro %}

{% macro pct(num, den, digits=2) -%}
    round((100.0 * ({{ num }}) / nullif({{ den }}, 0))::numeric, {{ digits }})
{%- endmacro %}
