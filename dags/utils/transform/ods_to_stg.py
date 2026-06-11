from airflow.providers.postgres.hooks.postgres import PostgresHook
import numpy as np
import pandas as pd

def load_stg_item_category():
    hook = PostgresHook(postgres_conn_id='postgres')
    return hook.get_df(f'SELECT * FROM ods.itemcategories')

def load_stg_buying_category():
    hook = PostgresHook(postgres_conn_id='postgres')
    return (
        hook.get_df(f'SELECT * FROM ods.orders')
        ['BuyingCategory']
        .drop_duplicates()
        .to_frame()
    )


def load_stg_region():
    hook = PostgresHook(postgres_conn_id='postgres')
    return (
        hook.get_df(f'SELECT * FROM ods.customers')
        ['Bolge']
        .replace(to_replace=r'^Akden$', value='Akdeniz', regex=True)
        .drop_duplicates()
        .to_frame()
    )

def load_stg_merchant():
    hook = PostgresHook(postgres_conn_id='postgres')
    merchants = hook.get_df(f'SELECT * FROM ods.merchants')
    ods_orders = hook.get_df(f'SELECT * FROM ods.orders')[['MerchantNo', 'item_category']].drop_duplicates()

    return (
        merchants
            .drop_duplicates()
            .merge(ods_orders, how='left', on='MerchantNo')
            .replace(to_replace={'MerchantNo': 'merchant_', 'MerchantName': 'merchantname_'}, value='', regex=True)
    )

def load_stg_brand():
    hook = PostgresHook(postgres_conn_id='postgres')
    return (
        hook
            .get_df(f'SELECT * FROM ods.brands')
            ['Brand']
            .drop_duplicates()
            .replace(to_replace=r'brand_', value='', regex=True)
            .to_frame()
    )

def load_stg_customer():
    hook = PostgresHook(postgres_conn_id='postgres')
    return (
        hook
            .get_df(f'SELECT * FROM ods.customers')
            ['Customer']
            .drop_duplicates()
            .replace(to_replace=r'customer_', value='', regex=True)
            .to_frame()
    )

def load_stg_product():
    hook = PostgresHook(postgres_conn_id='postgres')

    orders = hook.get_df(f'SELECT * FROM ods.orders')
    ods_brands = hook.get_df(f'SELECT * FROM ods.brands').replace(to_replace='brand_', value='', regex=True)
    stg_brand = hook.get_df(f'SELECT * FROM stg.brand')

    sku_brand = (
        ods_brands
        .merge(stg_brand, how='left', left_on='Brand', right_on='brand_name')
        .drop_duplicates()[['Sku', 'brand_id']]
    )

    return (
        orders
            .assign(
                buying_category_id=np.where(orders['BuyingCategory'] == 'Petshop', 1, np.where(orders['BuyingCategory'] == 'Bilgisayar', 2, 3))
            )
            .merge(sku_brand, how='left', on='Sku')
            [['Sku', 'brand_id', 'buying_category_id']]
            .drop_duplicates()
            .replace(to_replace={'Sku': 'sku_', 'Brand': 'brand_' }, value='', regex=True)
            .rename(columns={'Sku': 'product_id'})
    )


def load_stg_order():

    hook = PostgresHook(postgres_conn_id='postgres')

    orders = hook.get_df(f'SELECT * FROM ods.orders')
    orders['Sales'] = orders['Sales'].replace(to_replace=',', value='.', regex=True).astype(float)
    orders['ReturnSales'] = orders['ReturnSales'].replace(to_replace=',', value='.', regex=True).astype(float)
    orders['CancelSales'] = orders['CancelSales'].replace(to_replace=',', value='.', regex=True).astype(float)
    orders['Pcs'] = orders['Pcs'].astype(int)
    orders['calculated_sales'] = orders['Sales'] + orders['ReturnSales'] + orders['CancelSales']
    orders['gross_sales'] = orders['Sales'] + orders['CancelSales']
    orders['Update_Date'] = pd.to_datetime(orders['Update_Date'], format='%Y-%m-%d %H:%M:%S')

    orders = orders.groupby('OrderNo').agg(
        all_sales=('Sales', 'sum'),
        all_return_sales=('ReturnSales', 'sum'),
        all_cancel_sales=('CancelSales', 'sum'),
        all_calculated_sales=('calculated_sales', 'sum'), 
        all_gross_sales=('gross_sales', 'sum'), 
        all_pcs=('Pcs', 'sum'), 
        idate=('Update_Date', 'min'), 
        udate=('Update_Date', 'max'))
    orders['udate'] = orders['udate'].where(orders['udate'] == orders['idate'])
    
    ods_customers = hook.get_df(f'SELECT * FROM ods.customers').replace(to_replace='customer_', value='', regex=True)
    stg_customer = hook.get_df(f'SELECT * FROM stg.customer')

    ods_customers = ods_customers[['order_no', 'Customer']].drop_duplicates()
    merged_customers = ods_customers.merge(stg_customer, how='left', left_on='Customer', right_on='customer_name')
    final_df = (
        orders
            .merge(merged_customers, how='left', left_on='OrderNo', right_on='order_no')
            .replace(to_replace={'order_no': 'order_'}, value='', regex=True)
            [['order_no', 'customer_id', 'all_sales', 'all_return_sales', 'all_cancel_sales', 'all_calculated_sales', 'all_gross_sales', 'all_pcs', 'idate', 'udate']]
    )
    return final_df.astype(object).where(final_df.notna(), None)


def load_stg_order_details():
    import pandas as pd
    hook = PostgresHook(postgres_conn_id='postgres')

    orders = hook.get_df(f'SELECT * FROM ods.orders')
    orders['Sales'] = orders['Sales'].replace(to_replace=',', value='.', regex=True).astype(float)
    orders['ReturnSales'] = orders['ReturnSales'].replace(to_replace=',', value='.', regex=True).astype(float)
    orders['CancelSales'] = orders['CancelSales'].replace(to_replace=',', value='.', regex=True).astype(float)
    orders['Pcs'] = orders['Pcs'].astype(int)
    orders['calculated_sales'] = orders['Sales'] + orders['ReturnSales'] + orders['CancelSales']
    orders['gross_sales'] = orders['Sales'] + orders['CancelSales']
    orders['Update_Date'] = pd.to_datetime(orders['Update_Date'], format='%Y-%m-%d %H:%M:%S')

    return (
        orders
            .replace(
                to_replace={'OrderNo': 'order_', 'Sku': 'sku_', 'MerchantNo': 'merchant_'}, 
                value='', 
                regex=True
            )
            .rename(columns={'OrderNo': 'order_id', 'Sku': 'product_id', 'MerchantNo': 'merchant_id', 'Pcs': 'pcs', 'Sales': 'sales', 'ReturnSales': 'return_sales', 'CancelSales': 'cancel_sales', 'Update_Date': 'update_date'})
            [['order_id', 'product_id', 'merchant_id', 'pcs', 'sales', 'return_sales', 'cancel_sales', 'calculated_sales', 'gross_sales', 'update_date']]
            .drop_duplicates()
            .query('merchant_id != "6c783a91"')
    )

def load_stg_order_region():
    hook = PostgresHook(postgres_conn_id='postgres')
    customers = hook.get_df(f'SELECT * FROM ods.customers')
    stg_region = hook.get_df(f'SELECT * FROM stg.region')

    return (
        customers
            .drop_duplicates()
            .replace(to_replace=r'^Akden$', value='Akdeniz', regex=True)
            .merge(stg_region, how='left', left_on='Bolge', right_on='region_name')
            .replace(to_replace={'order_no': 'order_'}, value='', regex=True)
            [['order_no', 'region_id']]
            .rename(columns={'order_no': 'order_id'})
    )

transform_funcs = {
    'stg.item_category': load_stg_item_category,
    'stg.buying_category': load_stg_buying_category,
    'stg.region': load_stg_region,
    'stg.merchant': load_stg_merchant,
    'stg.brand': load_stg_brand,
    'stg.customer': load_stg_customer,
    'stg.product': load_stg_product,
    'stg.order': load_stg_order,
    'stg.order_details': load_stg_order_details,
    'stg.order_region': load_stg_order_region,
}
