-- Common dbt macros reused across models

-- date_spine: generate a sequence of dates between start and end
{% macro date_spine(start_date, end_date) %}
    with date_series as (
        select sequence(
            date '{{ start_date }}',
            date '{{ end_date }}',
            interval '1' day
        ) as dates
    )
    select date from date_series cross join unnest(dates) as t(date)
{% endmacro %}


-- safe_divide: avoids division by zero
{% macro safe_divide(numerator, denominator) %}
    case when {{ denominator }} = 0 then null
         else {{ numerator }} / {{ denominator }}
    end
{% endmacro %}


-- is_current_day: filter to today's partition
{% macro is_current_day() %}
    year  = year(current_date) and
    month = month(current_date) and
    day   = day(current_date)
{% endmacro %}


-- generate_surrogate_key: MD5-based surrogate key from a list of columns
{% macro generate_surrogate_key(columns) %}
    md5(concat_ws('|', {% for col in columns %}cast({{ col }} as varchar){% if not loop.last %}, {% endif %}{% endfor %}))
{% endmacro %}
