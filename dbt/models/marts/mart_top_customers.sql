select
    row_number() over (
        order by sum(f.total_amount) desc, c.customer_id
    ) as customer_rank,
    c.customer_id,
    c.customer_name,
    c.region,
    count(*)            as total_orders,
    sum(f.total_amount) as total_spending
from {{ ref('fact_sales') }}   f
join {{ ref('dim_customer') }} c on f.customer_id = c.customer_id
group by c.customer_id, c.customer_name, c.region
order by customer_rank
