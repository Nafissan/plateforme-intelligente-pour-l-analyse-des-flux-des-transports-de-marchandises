{#- Règle ligne à ligne : retourne les lignes qui ne la respectent pas. -#}
{% test expression_is_true(model, expression, where='true') %}
select * from {{ model }} where ({{ where }}) and not coalesce(({{ expression }}), false)
{% endtest %}
