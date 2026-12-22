with 

sales_by_customer as (
    select  
        {{ dbt_utils.star(from=ref('int_sales_aggregated_to_customer'), except=[
        "customer_email",
        "customer_phone_number",
        "customer_post_code",
        "customer_first_name",
        "customer_last_name"
        ]) }}
    from {{ ref('int_sales_aggregated_to_customer') }}

),

customer_analysis_dashboard_aggregated_to_customer as (
    select 
    *
    from sales_by_customer
)

SELECT 
*
FROM 
customer_analysis_dashboard_aggregated_to_customer