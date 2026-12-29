{#
    One Big Table, une ligne par article vendu (order_item_id).
    Pilotée par métadonnées : ajouter une table = ajouter un bloc dans configs.
    Les employés n'y sont pas joints : la source ne dit pas qui a réalisé la vente,
    et une jointure par magasin dupliquerait chaque ligne par employé.
#}
{% set configs = [
    {
        "table": ref('orders_t'),
        "columns": """
            o.order_id,
            o.store_id,
            o.order_timestamp,
            o.payment_method,
            o.order_status,
            o.total_amount,
            o.created_timestamp AS order_created_timestamp,
            o.updated_timestamp AS order_updated_timestamp,
            o.is_active AS order_is_active,
            o.processed_at AS order_processed_at,
            current_timestamp() AS obt_b_processed_at
        """,
        "alias": "o"
    },
    {
        "table": ref('customers_t'),
        "columns": """
            c.customer_id,
            c.first_name AS customer_first_name,
            c.last_name AS customer_last_name,
            c.email AS customer_email,
            c.phone AS customer_phone,
            c.city AS customer_city,
            c.province AS customer_province,
            c.country AS customer_country,
            c.created_timestamp AS customer_created_timestamp,
            c.updated_timestamp AS customer_updated_timestamp,
            c.is_active AS customer_is_active,
            c.processed_at AS customer_processed_at
        """,
        "alias": "c",
        "join_condition": "o.customer_id = c.customer_id"
    },
    {
        "table": ref('order_items_t'),
        "columns": """
            oi.order_item_id,
            oi.quantity,
            oi.unit_price,
            oi.line_amount,
            oi.created_timestamp AS order_item_created_timestamp,
            oi.updated_timestamp AS order_item_updated_timestamp,
            oi.is_active AS order_item_is_active,
            oi.processed_at AS order_item_processed_at
        """,
        "alias": "oi",
        "join_condition": "o.order_id = oi.order_id"
    },
    {
        "table": ref('products_t'),
        "columns": """
            p.product_id,
            p.product_name,
            p.category,
            p.brand,
            p.price,
            p.created_timestamp AS product_created_timestamp,
            p.updated_timestamp AS product_updated_timestamp,
            p.is_active AS product_is_active,
            p.processed_at AS product_processed_at
        """,
        "alias": "p",
        "join_condition": "oi.product_id = p.product_id"
    },
    {
        "table": ref('stores_t'),
        "columns": """
            s.store_name,
            s.city AS store_city,
            s.province AS store_province,
            s.country AS store_country,
            s.created_timestamp AS store_created_timestamp,
            s.updated_timestamp AS store_updated_timestamp,
            s.is_active AS store_is_active,
            s.processed_at AS store_processed_at
        """,
        "alias": "s",
        "join_condition": "o.store_id = s.store_id"
    }
] %}
select
    {% for cfg in configs %}
        {{ cfg['columns'] }}{% if not loop.last %},{% endif %}
    {% endfor %}
from
    {% for cfg in configs %}
        {% if loop.first %}
            {{ cfg['table'] }} {{ cfg['alias'] }}
        {% else %}
            left join {{ cfg['table'] }} {{ cfg['alias'] }}
                on {{ cfg['join_condition'] }}
        {% endif %}
    {% endfor %}
