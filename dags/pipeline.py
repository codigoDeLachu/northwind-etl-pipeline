# ETL pipeline for the Northwind dataset.
# Extracts data from PostgreSQL OLTP, transforms it into star schema,
# and loads it into a Data Warehouse (PostgreSQL DW)
# Orchestrated with Apache Airflow

import pandas as pd
import psycopg2
from sqlalchemy import create_engine
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

# Extract all soruce tables from the OLTP database
# Data is serialized to JSON and passed between tasks via Airflow XCom
def extract(**kwargs):
    engine = create_engine('postgresql://user_northwind:password_northwind@northwind-oltp:5432/northwind_oltp')

    df_orders = pd.read_sql("SELECT * FROM orders", engine)
    df_order_details = pd.read_sql("SELECT * FROM order_details", engine)
    df_products = pd.read_sql("SELECT * FROM products", engine)
    df_categories = pd.read_sql("SELECT * FROM categories", engine)
    df_customers = pd.read_sql("SELECT * FROM customers", engine)
    df_employees = pd.read_sql("SELECT * FROM employees", engine)
    df_shippers = pd.read_sql("SELECT * FROM shippers", engine)

    kwargs['ti'].xcom_push(key = "orders", value = df_orders.to_json())
    kwargs['ti'].xcom_push(key = "order_details", value = df_order_details.to_json())
    kwargs['ti'].xcom_push(key = "products", value = df_products.to_json())
    kwargs['ti'].xcom_push(key = "categories", value = df_categories.to_json())
    kwargs['ti'].xcom_push(key = "customers", value = df_customers.to_json())
    kwargs['ti'].xcom_push(key = "employees", value = df_employees.to_json())
    kwargs['ti'].xcom_push(key = "shippers", value = df_shippers.to_json())


def transform_dim_customer(**kwargs):
    df_customers = pd.read_json(kwargs['ti'].xcom_pull(key = "customers", task_ids = 'extract'))
    
    df_dim_customer = df_customers[["customer_id", "company_name", "contact_name", "contact_title", "phone", "fax"]]

    kwargs['ti'].xcom_push(key = "dim_customer", value = df_dim_customer.to_json())

# Products and categories are joined to enrich the product dimension
# with category_name, avoiding the need for a separate dim_category
def transform_dim_product(**kwargs):
    df_products = pd.read_json(kwargs['ti'].xcom_pull(key = "products", task_ids = 'extract'))
    df_categories = pd.read_json(kwargs['ti'].xcom_pull(key = "categories", task_ids = 'extract'))
    
    df_dim_product = pd.merge(df_products, df_categories, on = "category_id")
    df_dim_product = df_dim_product[["product_id", "product_name", "category_name", "unit_price"]]

    kwargs['ti'].xcom_push(key = "dim_product", value = df_dim_product.to_json())

def transform_dim_employee(**kwargs):
    df_employees = pd.read_json(kwargs['ti'].xcom_pull(key = "employees", task_ids = 'extract'))

    df_dim_employee = df_employees[["employee_id", "last_name", "first_name", "title", "country"]]

    kwargs['ti'].xcom_push(key = "dim_employee", value = df_dim_employee.to_json())

def transform_dim_shipper(**kwargs):
    df_shippers = pd.read_json(kwargs['ti'].xcom_pull(key = "shippers", task_ids = 'extract'))

    df_dim_shipper = df_shippers[["shipper_id", "company_name"]]

    kwargs['ti'].xcom_push(key = "dim_shipper", value = df_dim_shipper.to_json())

# Address dimension is derived from orders (ship_* columns)
# drop_duplicates ensures one row per unique shipping address
def transform_dim_address(**kwargs):
    df_orders = pd.read_json(kwargs['ti'].xcom_pull(key = "orders", task_ids = 'extract'))

    df_dim_address = df_orders[["ship_address", "ship_city", "ship_region", "ship_postal_code", "ship_country"]]
    df_dim_address = df_dim_address.drop_duplicates()

    kwargs['ti'].xcom_push(key = "dim_address", value = df_dim_address.to_json())

# Date dimension covers all dates from order_date, required_date and shipped_date
# Enriched with year, quarter, month, day and weekday attributes
def transform_dim_date(**kwargs):
    df_orders = pd.read_json(kwargs['ti'].xcom_pull(key = "orders", task_ids = 'extract'))

    df_dim_date = pd.concat([
        df_orders["order_date"],
        df_orders["required_date"],
        df_orders["shipped_date"]
    ])
    df_dim_date = df_dim_date.drop_duplicates().dropna()
    df_dim_date = pd.to_datetime(df_dim_date)
    df_dim_date = df_dim_date.to_frame(name = 'full_date')

    df_dim_date['year'] = df_dim_date['full_date'].dt.year
    df_dim_date['quarter'] = df_dim_date['full_date'].dt.quarter
    df_dim_date['month'] = df_dim_date['full_date'].dt.month
    df_dim_date['month_name'] = df_dim_date['full_date'].dt.strftime('%B')
    df_dim_date['day'] = df_dim_date['full_date'].dt.day
    df_dim_date['weekday_name'] = df_dim_date['full_date'].dt.strftime('%A')
    df_dim_date['full_date'] = df_dim_date['full_date'].dt.strftime("%Y-%m-%d")
    df_dim_date = df_dim_date.reset_index(drop=True)

    kwargs['ti'].xcom_push(key= "dim_date", value = df_dim_date.to_json())

# All DW tables are truncated before each load
# RESTART IDENTITY resets surrogate keys (serial) to 1
# Sentinel row (-1) inserted into dim_date to handle orders with no shipped_date
def truncate_dw_tables(**kwargs):
    conn = psycopg2.connect(
        host="northwind_dw",
        database="northwind_dw",
        user="user_northwind",
        password="password_northwind",
        port=5432
    )
    cursor = conn.cursor()

    cursor.execute("TRUNCATE TABLE fact_orders RESTART IDENTITY CASCADE")
    cursor.execute("""
        TRUNCATE TABLE
            dim_customer,
            dim_product,
            dim_employee,
            dim_shipper,
            dim_address,
            dim_date
        RESTART IDENTITY CASCADE
    """)

    cursor.execute("""
                   INSERT INTO dim_date (date_key, full_date, year, quarter, month, month_name, day, weekday_name)
                   VALUES (-1, NULL, NULL, NULL, NULL, 'N/A', NULL, 'N/A')
                   """)
    conn.commit()
    cursor.close()
    conn.close()

def load_dim_customer(**kwargs):
    df_dim_customer = pd.read_json(kwargs['ti'].xcom_pull(key = "dim_customer", task_ids = 'transform_dim_customer'))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    for _, row in df_dim_customer.iterrows():
        cursor.execute("""
                       INSERT INTO dim_customer (customer_id, company_name, contact_name, contact_title, phone, fax)
                       VALUES (%s, %s, %s, %s, %s, %s)
                       ON CONFLICT (customer_id) DO NOTHING
                       """, (
                           row['customer_id'],
                           row['company_name'],
                           row['contact_name'],
                           row['contact_title'],
                           row['phone'],
                           row['fax']
                       ))
        
    conn.commit()
    cursor.close()
    conn.close()

def load_dim_product(**kwargs):
    df_dim_product = pd.read_json(kwargs['ti'].xcom_pull(key = "dim_product", task_ids = "transform_dim_product"))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    for _, row in df_dim_product.iterrows():
        cursor.execute("""
                       INSERT INTO dim_product (product_id, product_name, category_name, unit_price)
                       VALUES (%s, %s, %s, %s)
                       ON CONFLICT (product_id) DO NOTHING
                       """, (
                           row['product_id'],
                           row['product_name'],
                           row['category_name'],
                           row['unit_price']
                       ))
    
    conn.commit()
    cursor.close()
    conn.close()

def load_dim_employee(**kwargs):
    df_dim_employee = pd.read_json(kwargs['ti'].xcom_pull(key = "dim_employee", task_ids = "transform_dim_employee"))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    for _, row in df_dim_employee.iterrows():
        cursor.execute("""
                       INSERT INTO dim_employee (employee_id, last_name, first_name, title, country)
                       VALUES (%s, %s, %s, %s, %s)
                       ON CONFLICT (employee_id) DO NOTHING
                       """, (
                           row['employee_id'],
                           row['last_name'],
                           row['first_name'],
                           row['title'],
                           row['country']
                       ))
    
    conn.commit()
    cursor.close()
    conn.close()

def load_dim_shipper(**kwargs):
    df_dim_shipper = pd.read_json(kwargs['ti'].xcom_pull(key = "dim_shipper", task_ids = "transform_dim_shipper"))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    for _, row in df_dim_shipper.iterrows():
        cursor.execute("""
            INSERT INTO dim_shipper (shipper_id, company_name)
            VALUES (%s, %s)
            ON CONFLICT (shipper_id) DO NOTHING
        """, (
            row['shipper_id'],
            row['company_name']
        ))

    conn.commit()
    cursor.close()
    conn.close()


def load_dim_address(**kwargs):
    df_dim_address = pd.read_json(kwargs['ti'].xcom_pull(key = "dim_address", task_ids = "transform_dim_address"))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    for _, row in df_dim_address.iterrows():
        cursor.execute("""
            INSERT INTO dim_address (ship_address, ship_city, ship_region, ship_postal_code, ship_country)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            row['ship_address'],
            row['ship_city'],
            row['ship_region'],
            row['ship_postal_code'],
            row['ship_country']
        ))

    conn.commit()
    cursor.close()
    conn.close()


def load_dim_date(**kwargs):
    df_dim_date = pd.read_json(kwargs['ti'].xcom_pull(key = "dim_date", task_ids = "transform_dim_date"))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    df_dim_date['full_date'] = pd.to_datetime(df_dim_date['full_date']).dt.strftime("%Y-%m-%d")

    for _, row in df_dim_date.iterrows():
        cursor.execute("""
            INSERT INTO dim_date (full_date, year, quarter, month, month_name, day, weekday_name)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (full_date) DO NOTHING
        """, (
            row['full_date'],
            row['year'],
            row['quarter'],
            row['month'],
            row['month_name'],
            row['day'],
            row['weekday_name']
        ))

    conn.commit()
    cursor.close()
    conn.close()

# Builds the fact table by joining orders with order_details
# then resolving all foreign keys from the DW dimension tables
# drop_duplicates on dim reads prevents cartesian product if duplicates exist
def transform_fact_orders(**kwargs):
    df_orders = pd.read_json(kwargs['ti'].xcom_pull(key = "orders", task_ids = "extract"))
    df_order_details = pd.read_json(kwargs['ti'].xcom_pull(key = "order_details", task_ids = "extract"))

    engine = create_engine('postgresql://user_northwind:password_northwind@northwind_dw:5432/northwind_dw')
    df_dim_customer = pd.read_sql("SELECT customer_id, customer_key FROM dim_customer", engine).drop_duplicates(subset=['customer_id'])
    df_dim_product = pd.read_sql("SELECT product_id, product_key FROM dim_product", engine).drop_duplicates(subset=['product_id'])
    df_dim_employee = pd.read_sql("SELECT employee_id, employee_key FROM dim_employee", engine).drop_duplicates(subset=['employee_id'])
    df_dim_shipper = pd.read_sql("SELECT shipper_id, shipper_key FROM dim_shipper", engine).drop_duplicates(subset=['shipper_id'])
    df_dim_address = pd.read_sql("SELECT ship_address, ship_city, ship_country, ship_address_key FROM dim_address", engine).drop_duplicates(subset=['ship_address', 'ship_city', 'ship_country'])
    df_dim_date = pd.read_sql("SELECT full_date, date_key FROM dim_date", engine).drop_duplicates(subset=['full_date'])

    df_fact_orders = pd.merge(df_orders, df_order_details, on = 'order_id')
    df_fact_orders = pd.merge(df_fact_orders, df_dim_customer, on = "customer_id", how = "left")
    df_fact_orders = pd.merge(df_fact_orders, df_dim_product, on = "product_id", how = "left")
    df_fact_orders = pd.merge(df_fact_orders, df_dim_employee, on = "employee_id", how = "left")
    df_fact_orders = pd.merge(df_fact_orders, df_dim_shipper, left_on = "ship_via", right_on = "shipper_id", how = "left")
    df_fact_orders = pd.merge(df_fact_orders, df_dim_address, on = ["ship_address", "ship_city", "ship_country"], how = "left")

    df_fact_orders['order_date'] = pd.to_datetime(df_fact_orders['order_date']).dt.strftime("%Y-%m-%d")
    df_fact_orders['required_date'] = pd.to_datetime(df_fact_orders['required_date']).dt.strftime("%Y-%m-%d")
    df_fact_orders['shipped_date'] = pd.to_datetime(df_fact_orders['shipped_date']).dt.strftime("%Y-%m-%d")
    df_dim_date['full_date'] = pd.to_datetime(df_dim_date['full_date']).dt.strftime("%Y-%m-%d")

    df_fact_orders = pd.merge(df_fact_orders, df_dim_date.rename(columns = {"date_key": "order_date_key", "full_date": "order_date_match"}),
                              left_on = "order_date", right_on = "order_date_match", how = "left")
    df_fact_orders = pd.merge(df_fact_orders, df_dim_date.rename(columns = {"date_key": "required_date_key", "full_date": "required_date_match"}),
                              left_on = "required_date", right_on = "required_date_match", how = "left")
    df_fact_orders = pd.merge(df_fact_orders, df_dim_date.rename(columns = {"date_key": "shipped_date_key", "full_date": "shipped_date_match"}),
                              left_on = "shipped_date", right_on = "shipped_date_match", how = "left")
    df_fact_orders['shipped_date_key'] = df_fact_orders['shipped_date_key'].fillna(-1).astype(int)

    df_fact_orders['total_amount'] = df_fact_orders['quantity'] * df_fact_orders['unit_price'] * (1 - df_fact_orders['discount'])

    df_fact_orders = df_fact_orders[[
        "order_id",
        "customer_key",
        "product_key",
        "employee_key",
        "shipper_key",
        "ship_address_key",
        "order_date_key",
        "shipped_date_key",
        "required_date_key",
        "quantity",
        "unit_price",
        "discount",
        "total_amount"
    ]]

    kwargs['ti'].xcom_push(key = "fact_orders", value = df_fact_orders.to_json())

# Explicit casting from numpy types to Python native types
# required by psycopg2 for correct SQL parameter binding
def load_fact_orders(**kwargs):
    df_fact_orders = pd.read_json(kwargs['ti'].xcom_pull(key = "fact_orders", task_ids = "transform_fact_orders"))

    conn = psycopg2.connect(
        host = "northwind_dw",
        database = "northwind_dw",
        user = "user_northwind",
        password = "password_northwind",
        port = 5432
    )
    cursor = conn.cursor()

    for _, row in df_fact_orders.iterrows():
        cursor.execute("""
                       INSERT INTO fact_orders (order_id, customer_key, product_key, employee_key, shipper_key, ship_address_key, order_date_key, shipped_date_key, required_date_key, quantity, unit_price, discount, total_amount)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                       """, (
                           int(row['order_id']),
                           int(row['customer_key']),
                           int(row['product_key']),
                           int(row['employee_key']),
                           int(row['shipper_key']),
                           int(row['ship_address_key']),
                           int(row['order_date_key']),
                           int(row['shipped_date_key']),
                           int(row['required_date_key']),
                           int(row['quantity']),
                           float(row['unit_price']),
                           float(row['discount']),
                           float(row['total_amount'])
                       ))
    
    conn.commit()
    cursor.close()
    conn.close()


default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# DAG runs daily but catchup is disabled — only the latest run is triggered
# truncate_dw_tables runs in parallel with transforms, before any load task
with DAG(
    dag_id = 'northwind_etl',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup = False
) as dag:

    task_extract = PythonOperator(
        task_id = 'extract',
        python_callable = extract
    )

    task_transform_dim_customer = PythonOperator(
        task_id = 'transform_dim_customer',
        python_callable = transform_dim_customer
    )

    task_transform_dim_product = PythonOperator(
        task_id = 'transform_dim_product',
        python_callable = transform_dim_product
    )

    task_transform_dim_employee = PythonOperator(
        task_id = 'transform_dim_employee',
        python_callable = transform_dim_employee
    )

    task_transform_dim_shipper = PythonOperator(
        task_id = 'transform_dim_shipper',
        python_callable = transform_dim_shipper
    )

    task_transform_dim_address = PythonOperator(
        task_id = 'transform_dim_address',
        python_callable = transform_dim_address
    )

    task_transform_dim_date = PythonOperator(
        task_id = 'transform_dim_date',
        python_callable = transform_dim_date
    )

    task_load_dim_customer = PythonOperator(
        task_id = 'load_dim_customer',
        python_callable = load_dim_customer
    )

    task_load_dim_product = PythonOperator(
        task_id = 'load_dim_product',
        python_callable = load_dim_product
    )

    task_load_dim_employee = PythonOperator(
        task_id = 'load_dim_employee',
        python_callable = load_dim_employee
    )

    task_load_dim_shipper = PythonOperator(
        task_id = 'load_dim_shipper',
        python_callable = load_dim_shipper
    )

    task_load_dim_address = PythonOperator(
        task_id = 'load_dim_address',
        python_callable = load_dim_address
    )

    task_load_dim_date = PythonOperator(
        task_id = 'load_dim_date',
        python_callable = load_dim_date
    )

    task_transform_fact_orders = PythonOperator(
        task_id = 'transform_fact_orders',
        python_callable = transform_fact_orders
    )

    task_load_fact_orders = PythonOperator(
        task_id = 'load_fact_orders',
        python_callable = load_fact_orders
    )

    task_truncate_dw = PythonOperator(
        task_id = 'truncate_dw_tables',
        python_callable = truncate_dw_tables
    )

    task_extract >> [
        task_transform_dim_customer,
        task_transform_dim_product,
        task_transform_dim_employee,
        task_transform_dim_shipper,
        task_transform_dim_address,
        task_transform_dim_date,
        task_truncate_dw
    ]

    [task_transform_dim_customer, task_truncate_dw] >> task_load_dim_customer
    [task_transform_dim_product,  task_truncate_dw] >> task_load_dim_product
    [task_transform_dim_employee, task_truncate_dw] >> task_load_dim_employee
    [task_transform_dim_shipper,  task_truncate_dw] >> task_load_dim_shipper
    [task_transform_dim_address,  task_truncate_dw] >> task_load_dim_address
    [task_transform_dim_date,     task_truncate_dw] >> task_load_dim_date

    [
        task_load_dim_customer,
        task_load_dim_product,
        task_load_dim_employee,
        task_load_dim_shipper,
        task_load_dim_address,
        task_load_dim_date
    ] >> task_transform_fact_orders >> task_load_fact_orders