{% test unique_combination(model, columns) %}
-- Duplicate keys across a set of columns.
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
