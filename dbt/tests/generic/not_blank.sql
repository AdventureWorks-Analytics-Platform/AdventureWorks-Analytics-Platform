{# Fails on NULL and on text that is empty after trimming. #}
{% test not_blank(model, column_name) %}
select * from {{ model }} where coalesce(trim({{ column_name }}), '') = ''
{% endtest %}
