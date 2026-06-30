
# Food Delivery ETL Pipeline - Roll Number 42

## Project Overview

This  project implements an ETL pipeline using Apache Airflow to process food delivery data. The pipeline extracts data from CSV files, validates and
 transforms it, then loads it into a MySQL database for reporting.

## Tech Stack

* Apache Airflow 2.9.0
* MySQL 8.0
* Python 3.12
* Docker & Docker Compose

## Pipeline Tasks

1. **Extract** - Read CSV data from `/opt/airflow/data/domain_2_food_delivery.csv`
2. **Validate** - Fix missing values, negative prices, and invalid delivery times
3. **Transform** - Calculate revenue, categorize delivery speed, and aggregate by restaurant
4. **Load** - Load data into MySQL (staging and reporting tables)
5. **Notify** - Log execution summary with key metrics

## How to Run

**bash**

```
docker compose up -d
```

Access Airflow UI at `http://localhost:8080` (admin/admin123)

## Database Tables

* `staging.cleaned_orders` - Cleaned order data
* `reporting.restaurant_performance` - Aggregated restaurant metrics

## Author

Name: Rahul Gupta | Roll Number: 42 | Domain: Food Delivery

