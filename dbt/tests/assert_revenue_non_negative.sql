-- singular test: returns rows that violate the business rule (dbt fails if any are returned)
select * from {{ ref('fct_revenue') }} where revenue < 0
