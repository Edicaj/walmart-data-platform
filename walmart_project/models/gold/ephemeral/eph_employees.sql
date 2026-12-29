-- Lu depuis silver_t : un employé se rattache à un magasin, pas à une vente.
select
    employee_id,
    first_name as employee_first_name,
    last_name as employee_last_name,
    email as employee_email,
    job_title,
    salary,
    store_id,
    created_timestamp as employee_created_timestamp,
    updated_timestamp as employee_updated_timestamp,
    is_active as employee_is_active,
    processed_at as employee_processed_at,
    current_timestamp as employee_gold_processed_at
from
    {{ ref('employees_t') }}
