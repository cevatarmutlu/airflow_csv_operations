from airflow.providers.postgres.hooks.postgres import PostgresHook

def load_dwh_order():
    hook = PostgresHook(postgres_conn_id='postgres')
    order = hook.get_df('SELECT * FROM stg.order')
    customer = hook.get_df('SELECT * FROM stg.customer')

    
    dwh_order = (
        order
            .merge(customer, how='left', on='customer_id')
            [[
                'order_id',
                'customer_name',
                'all_sales',
                'all_return_sales',
                'all_cancel_sales',
                'all_calculated_sales',
                'all_gross_sales',
                'all_pcs',
                'idate',
                'udate'
            ]]
    )
    return dwh_order.astype(object).where(dwh_order.notna(), None)

def load_dwh_details():
    hook = PostgresHook(postgres_conn_id='postgres')
    stg_order_details = hook.get_df('SELECT * FROM stg.order_details')
    stg_product = hook.get_df('SELECT * FROM stg.product')
    stg_brand = hook.get_df('SELECT * FROM stg.brand')
    stg_buying_category = hook.get_df('SELECT * FROM stg.buying_category')
    stg_merchant = hook.get_df('SELECT * FROM stg.merchant')
    stg_item_category = hook.get_df('SELECT * FROM stg.item_category')

    temp_product = (
        stg_product
            .merge(stg_brand, how='left', on='brand_id')
            .merge(stg_buying_category, how='left', on='buying_category_id')
            [['product_id', 'brand_name', 'buying_category_name']]
    )

    temp_merchant = (
        stg_merchant
            .merge(stg_item_category, how='left', on='item_category_id')
            [['merchant_id', 'merchant_name', 'item_catagory_name']]
    )

    return (
        stg_order_details
            .merge(temp_product, how='left', on='product_id')
            .merge(temp_merchant, how='left', on='merchant_id')
            [['order_id', 'product_id', 'brand_name', 'buying_category_name', 'merchant_name', 'item_catagory_name', 'pcs', 'sales', 'return_sales', 'cancel_sales', 'calculated_sales', 'gross_sales', 'update_date']]
    )

def load_dwh_region():
    hook = PostgresHook(postgres_conn_id='postgres')
    stg_order_details = hook.get_df('SELECT * FROM stg.order_region')
    stg_region = hook.get_df('SELECT * FROM stg.region')

    return (
        stg_order_details
            .merge(stg_region, how='left', on='region_id')
            [['order_id', 'region_name']]
    )

transform_funcs = {
    'dwh.order': load_dwh_order,
    'dwh.order_details': load_dwh_details,
    'dwh.order_region': load_dwh_region
}