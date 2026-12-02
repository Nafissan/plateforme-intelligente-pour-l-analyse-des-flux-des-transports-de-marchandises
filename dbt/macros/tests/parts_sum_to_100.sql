{#- Les parts (en %) d'un groupe somment à 100, quand elles sont toutes calculées. -#}
{% test parts_sum_to_100(model, column_name, group_by, tolerance=0.1, where='true') %}
select {{ group_by | join(', ') }}, sum({{ column_name }}) as total_parts
from {{ model }}
where {{ where }}
group by {{ group_by | join(', ') }}
having count(*) = count({{ column_name }}) and abs(sum({{ column_name }}) - 100) > {{ tolerance }}
{% endtest %}
