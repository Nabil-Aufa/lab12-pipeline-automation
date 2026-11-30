with product_sales as (
    select
        p.category,
        p.product_id,
        p.product_name,
        sum(f.quantity)     as units_sold,
        sum(f.total_amount) as revenue
    from {{ ref('fact_sales') }}  f
    join {{ ref('dim_product') }} p on f.product_id = p.product_id
    group by p.category, p.product_id, p.product_name
)

select
    category,
    row_number() over (
        partition by category
        order by revenue desc, product_id
    ) as product_rank,
    product_id,
    product_name,
    units_sold,
    revenue
from product_sales
qualify product_rank <= 5
order by category, product_rank
