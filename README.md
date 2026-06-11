## Airflow CSV Operations

This project focuses on building a data model from specific CSV files, designing an ETL pipeline orchestrated by Apache Airflow, and executing analytical queries.

In this project, the environment is brought up with `docker`. `PostgreSQL` is used as the database where the data is stored.

### Database Architecture (PostgreSQL)

The database is structured into three distinct layers:

- `ODS`: The raw data layer. Data is ingested as-is without any modifications or transformations.
- `STG`: The stating layer, consisting of 9 tables where the core data model is structured.
- `DWH`: The analytics layer, containing 3 tables.


### Pipeline Orchestration (Apache Airflow)

The ETL workflow is managed by 3 separate DAGs:

- `csv_to_ods`: Writes the CSV files into the ODS layer.
- `ods_to_stg`: Populates the tables in the STG layer.
- `stg_to_dwh`: Populates the tables in the DWH layer.

In the ETL process, `pandas` is used for the transformation operations.

## Installation

Run the following command:

```bash
docker compose up -d;
```

Using the `docker compose ps` command, make sure all containers have moved to the `healthy` state. Then, by going to `http://localhost:8080`, you can view the Airflow interface.

You can also access PostgreSQL at `localhost:5432`. The other details are as follows:

- username: airflow
- password: airflow
- database:airflow


You need to add PostgreSQL connection to Airflow with the connection_id value set to `postgres`. The settings are as follows:

- host: airflow_csv_operations-postgres-1
- port: 5432
- username: airflow
- password: airflow
- database:airflow

## Details

### Database Architecture (PostgreSQL)

As mentioned earlier, there are 3 layers on the PostgreSQL. These are ODS, STG, DWH.

The tables in the ODS layer and the relationships between them are as follows:

<details>
<summary>ODS TABLES DIAGRAM</summary>

![stg](./images/ODS.drawio.png)

</details>

-----------

The tables in the STG layer and the relationships between them are as follows:

<details>
<summary>STG TABLES DIAGRAM</summary>

![stg](./images/STG.drawio.png)

</details>

-----------

The tables in the DWH layer and the relationships between them are as follows:

<details>
<summary>DWH TABLES DIAGRAM</summary>

![stg](./images/DWH.drawio.png)

</details>

-----------

<details>
<summary>ALL TABLES DIAGRAM</summary>

![stg](./images/all_tables.drawio.png)

</details>

### Pipeline Orchestration (Apache Airflow)

There are 3 DAGs for the ETL process. These are `csv_to_ods`, `ods_to_stg`, `stg_to_dwh`.


![stg](./images/etl.png)

The DAGs run in the following order, and when one DAG finishes it triggers the next:

`csv_to_ods` -> `ods_to_stg` -> `stg_to_dwh`


#### `csv_to_ods`

This DAG is implemented using the PostgresHook provided by Airflow. With the PostgresHook, PostgreSQL's COPY function is used, and the data is loaded into the ODS layer this way. You can see the code below:

```python
def write_csv_to_ods(csv_path, delimiter, schema, table):
    hook = PostgresHook(postgres_conn_id='postgres')

    sql = f"""
        COPY {schema}.{table}
        FROM STDIN
        WITH (FORMAT CSV, HEADER true, DELIMITER '{delimiter}')
    """
    hook.copy_expert(sql=sql, filename=csv_path)
```

<details>
<summary>csv_to_ods DIAGRAM</summary>

![stg](./images/csv_to_ods.png)

</details>

-----------------------

#### `ods_to_stg`

This DAG populates the tables in the STG layer using the tables in the ODS layer. Transformation operations are performed in this layer. These operations are done with `pandas`.

<details>
<summary>ods_to_stg DIAGRAM</summary>

![stg](./images/ods_to_stg.png)

</details>

-----------------------

#### `stg_to_dwh`

This DAG populates the tables in the DWH layer using the tables in the STG layer. Transformation operations are performed in this layer. These operations are done with `pandas`.

<details>
<summary>stg_to_dwh DIAGRAM</summary>

![stg](./images/stg_to_dwh.png)

</details>
