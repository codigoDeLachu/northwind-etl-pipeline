# Northwind ETL Pipeline

End-to-end ETL pipeline built on the Northwind dataset. 
Extracts data from a transactional PostgreSQL database (OLTP), 
transforms it into a star schema, and loads it into a data warehouse (DW).

## Architecture
```
PostgreSQL (OLTP)  →  Apache Airflow (ETL)  →  PostgreSQL (DW)  →  Metabase (BI)
```

## Tech Stack

- **Apache Airflow** — pipeline orchestration
- **PostgreSQL** — OLTP source database and Data Warehouse
- **pandas** — data transformation
- **Docker / docker-compose** — containerized infrastructure
- **Metabase** — BI layer (available at localhost:3000)

## Exploratory Data Analysis

Before building the pipeline, a thorough EDA was performed in `explore.ipynb` 
to understand the source data structure and assess data quality.

The notebook covers all 7 source tables (customers, orders, order_details, 
products, categories, employees, shippers) and for each one checks:

- Shape and data types
- Null values and their business context
- Duplicates

**Key findings:**
- `order_details` — 2155 rows, fully clean, no nulls or duplicates
- `orders` — 21 rows with null `shipped_date` (unshipped orders), intentionally kept
- `customers` — nulls in `region` and `fax` are expected and acceptable
- `employees` — null in `reports_to` for the top-level employee (CEO)

These findings directly informed the pipeline design — e.g. null `shipped_date` 
is handled by a sentinel value (`date_key = -1`) in `dim_date`.

## Data Model (Star Schema)
```
fact_orders
├── dim_customer
├── dim_product
├── dim_employee
├── dim_shipper
├── dim_address
└── dim_date
```

## How to Run

### Prerequisites
- Docker Desktop (min. 6GB RAM allocated)

### Steps

1. Clone the repository
```bash
   git clone https://github.com/TWOJ_USERNAME/northwind-etl.git
   cd northwind-etl
```

2. Start the stack
```bash
   docker-compose up -d
```

3. Wait ~2 minutes for all services to initialize, then open Airflow at **http://localhost:8080**
   - login: `airflow`
   - password: `airflow`

4. Trigger the `northwind_etl` DAG manually

5. After the DAG completes, open Metabase at **http://localhost:3000**

## DAG Overview

The pipeline runs the following tasks:
```
extract
├── transform_dim_customer  →  load_dim_customer
├── transform_dim_product   →  load_dim_product
├── transform_dim_employee  →  load_dim_employee
├── transform_dim_shipper   →  load_dim_shipper
├── transform_dim_address   →  load_dim_address
├── transform_dim_date      →  load_dim_date
└── truncate_dw_tables ─────────────────────────┐
                                                 ↓
                                    transform_fact_orders  →  load_fact_orders
```

Each run performs a full refresh — all DW tables are truncated before loading fresh data.