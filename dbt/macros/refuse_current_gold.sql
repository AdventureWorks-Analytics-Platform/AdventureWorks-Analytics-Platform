{# Rebuilding the schema Power BI reads would drop its views (dbt uses CASCADE). #}
{% macro refuse_current_gold(schema) %}
    {% if execute and load_relation(api.Relation.create(schema="gold", identifier="gold_current_pointer")) %}
        {% set current = run_query("select candidate_schema from gold.gold_current_pointer").columns[0].values() %}
        {% if schema in current %}
            {{ exceptions.raise_compiler_error(schema ~ " is the Gold in use; build the other one") }}
        {% endif %}
    {% endif %}
{% endmacro %}
