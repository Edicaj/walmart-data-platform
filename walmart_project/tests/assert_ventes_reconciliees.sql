-- Le total des ventes en gold doit être égal au total de la source.
-- Échoue si une jointure duplique ou perd des lignes.
with totaux as (
    select
        (select sum(line_amount) from {{ ref('fact_orders') }}) as total_gold,
        (select sum(line_amount) from {{ ref('order_items_t') }}) as total_source
)

select *
from totaux
where total_gold is null
   or total_source is null
   or abs(total_gold - total_source) > 0.01
