-- Grain : une ligne par article vendu.
-- total_amount est au niveau commande : il est dans dim_orders pour ne pas être sommé ici.
select
    order_item_id,
    order_id,
    customer_id,
    product_id,
    store_id,
    quantity,
    unit_price,
    line_amount
from
    {{ ref('obt_b') }}
