from airflow.providers.postgres.hooks.postgres import PostgresHook
import utils.transform as transform


def write_csv_to_ods(csv_path, delimiter, schema, table):
    hook = PostgresHook(postgres_conn_id='postgres')
    hook.run(f'TRUNCATE TABLE {schema}.{table}')

    sql = f"""
        COPY {schema}.{table}
        FROM STDIN
        WITH (FORMAT CSV, HEADER true, DELIMITER '{delimiter}')
    """
    hook.copy_expert(sql=sql, filename=csv_path)

def data_transform(target_schema, target_table, **kwargs):
    hook = PostgresHook(postgres_conn_id='postgres')

    transformed_df = transform.transform_funcs[f'{target_schema}.{target_table}']()

    hook.insert_rows(f'{target_schema}.{target_table}', transformed_df.values, commit_every=5000, **kwargs)
