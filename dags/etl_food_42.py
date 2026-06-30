from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
import pandas as pd
import logging

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'roll_42',
    'depends_on_past': False,
    'start_date': datetime(2026, 6, 27),
    'retries': 2,
    'retry_delay': timedelta(minutes=2)
}

dag = DAG(
    'etl_food_42',
    default_args=default_args,
    description='Food Delivery ETL Pipeline - Roll 42',
    schedule_interval='@daily',
    catchup=False,
    tags=['roll_42']
)

def extract_csv(**context):
    file_path = '/opt/airflow/data/domain_2_food_delivery.csv'
    df = pd.read_csv(file_path)
    
    df['delivery_time_mins'] = pd.to_numeric(df['delivery_time_mins'], errors='coerce')
    df['delivery_time_mins'] = df['delivery_time_mins'].fillna(0)
    df['item_price'] = pd.to_numeric(df['item_price'], errors='coerce')
    df['item_price'] = df['item_price'].fillna(0)
    
    logger.info(f"Extracted {len(df)} rows from CSV")
    temp_path = '/tmp/food_data.csv'
    df.to_csv(temp_path, index=False)
    context['ti'].xcom_push(key='temp_path', value=temp_path)
    context['ti'].xcom_push(key='row_count', value=len(df))
    return f"Extracted {len(df)} rows"

def validate_data(**context):
    ti = context['ti']
    temp_path = ti.xcom_pull(key='temp_path', task_ids='extract_csv')
    df = pd.read_csv(temp_path)
    errors = 0
    
    if df['restaurant_id'].isna().sum() > 0:
        df['restaurant_id'] = df['restaurant_id'].fillna('UNKNOWN')
        errors += 1
    
    df['item_price'] = df['item_price'].apply(lambda x: abs(x) if x < 0 else x)
    
    df['delivery_time_mins'] = df['delivery_time_mins'].apply(
        lambda x: abs(x) if x < 0 else x
    )
    
    avg_delivery = df[df['delivery_time_mins'] > 0]['delivery_time_mins'].mean()
    if pd.isna(avg_delivery):
        avg_delivery = 30
    
    df['delivery_time_mins'] = df['delivery_time_mins'].apply(
        lambda x: avg_delivery if x <= 0 else x
    )
    
    if df['quantity'].isna().sum() > 0:
        df['quantity'] = df['quantity'].fillna(1)
        errors += 1
    
    df['customer_id'] = df['customer_id'].fillna('UNKNOWN')
    
    valid_path = '/tmp/food_validated.csv'
    df.to_csv(valid_path, index=False)
    ti.xcom_push(key='valid_path', value=valid_path)
    ti.xcom_push(key='errors_fixed', value=errors)
    logger.info(f"Validation complete. Fixed {errors} issues")
    return f"Validated data, fixed {errors} issues"

def transform_data(**context):
    ti = context['ti']
    valid_path = ti.xcom_pull(key='valid_path', task_ids='validate_data')
    df = pd.read_csv(valid_path)
    
    df['total_revenue'] = df['quantity'] * df['item_price']
    
    def get_speed(mins):
        if pd.isna(mins) or mins <= 0:
            return 'Unknown'
        elif mins <= 30:
            return 'Fast'
        elif mins <= 45:
            return 'Medium'
        else:
            return 'Slow'
    
    df['delivery_speed'] = df['delivery_time_mins'].apply(get_speed)
    df['status'] = df['status'].fillna('Delivered')
    
    report_df = df.groupby(['restaurant_name', 'city']).agg({
        'order_id': 'count',
        'total_revenue': 'sum',
        'delivery_time_mins': 'mean'
    }).reset_index()
    report_df.columns = ['restaurant_name', 'city', 'total_orders', 'total_revenue', 'avg_delivery_time']
    report_df['avg_order_value'] = report_df['total_revenue'] / report_df['total_orders']
    
    staging_path = '/tmp/food_staging.csv'
    report_path = '/tmp/food_report.csv'
    
    df.to_csv(staging_path, index=False)
    report_df.to_csv(report_path, index=False)
    
    ti.xcom_push(key='staging_path', value=staging_path)
    ti.xcom_push(key='report_path', value=report_path)
    ti.xcom_push(key='total_revenue', value=float(df['total_revenue'].sum()))
    ti.xcom_push(key='top_restaurant', value=report_df.iloc[0]['restaurant_name'] if len(report_df) > 0 else 'N/A')
    
    logger.info(f"Transformation complete. {len(df)} rows transformed")
    return f"Transformed {len(df)} rows"

def load_to_mysql(**context):
    ti = context['ti']
    staging_path = ti.xcom_pull(key='staging_path', task_ids='transform_data')
    report_path = ti.xcom_pull(key='report_path', task_ids='transform_data')
    
    hook = MySqlHook(mysql_conn_id='mysql_default')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    cursor.execute("CREATE DATABASE IF NOT EXISTS raw")
    cursor.execute("CREATE DATABASE IF NOT EXISTS staging")
    cursor.execute("CREATE DATABASE IF NOT EXISTS reporting")
    conn.commit()
    
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS staging.cleaned_orders (
        order_id VARCHAR(20) PRIMARY KEY,
        customer_id VARCHAR(20),
        restaurant_name VARCHAR(100),
        item_name VARCHAR(100),
        category VARCHAR(50),
        quantity INT,
        item_price DECIMAL(10,2),
        total_revenue DECIMAL(10,2),
        delivery_time_mins INT,
        delivery_speed VARCHAR(20),
        city VARCHAR(50),
        status VARCHAR(20)
    )
    """)
    conn.commit()
    
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS reporting.restaurant_performance (
        id INT AUTO_INCREMENT PRIMARY KEY,
        restaurant_name VARCHAR(100),
        city VARCHAR(50),
        total_orders INT,
        total_revenue DECIMAL(10,2),
        avg_delivery_time DECIMAL(5,2),
        avg_order_value DECIMAL(10,2),
        report_date DATE DEFAULT (CURRENT_DATE)
    )
    """)
    conn.commit()
    
    staging_df = pd.read_csv(staging_path)
    report_df = pd.read_csv(report_path)
    
    cursor.execute("TRUNCATE TABLE staging.cleaned_orders")
    
    for _, row in staging_df.iterrows():
        sql = """
        INSERT INTO staging.cleaned_orders 
        (order_id, customer_id, restaurant_name, item_name, category, quantity, 
         item_price, total_revenue, delivery_time_mins, delivery_speed, city, status)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        values = (
            str(row['order_id']),
            str(row.get('customer_id', 'Unknown')),
            str(row['restaurant_name']),
            str(row['item_name']),
            str(row['category']),
            int(row['quantity']) if not pd.isna(row['quantity']) else 0,
            float(row['item_price']) if not pd.isna(row['item_price']) else 0,
            float(row['total_revenue']) if not pd.isna(row['total_revenue']) else 0,
            int(row['delivery_time_mins']) if not pd.isna(row['delivery_time_mins']) else 0,
            str(row['delivery_speed']),
            str(row['city']),
            str(row['status'])
        )
        cursor.execute(sql, values)
    
    cursor.execute("TRUNCATE TABLE reporting.restaurant_performance")
    
    for _, row in report_df.iterrows():
        sql = """
        INSERT INTO reporting.restaurant_performance 
        (restaurant_name, city, total_orders, total_revenue, avg_delivery_time, avg_order_value)
        VALUES (%s, %s, %s, %s, %s, %s)
        """
        values = (
            str(row['restaurant_name']),
            str(row['city']),
            int(row['total_orders']),
            float(row['total_revenue']),
            float(row['avg_delivery_time']),
            float(row['avg_order_value'])
        )
        cursor.execute(sql, values)
    
    conn.commit()
    cursor.close()
    conn.close()
    
    ti.xcom_push(key='loaded_count', value=len(staging_df))
    logger.info(f"Loaded {len(staging_df)} rows to staging and {len(report_df)} rows to reporting")
    return f"Loaded {len(staging_df)} rows"

def send_notification(**context):
    ti = context['ti']
    
    row_count = ti.xcom_pull(key='row_count', task_ids='extract_csv')
    errors = ti.xcom_pull(key='errors_fixed', task_ids='validate_data')
    revenue = ti.xcom_pull(key='total_revenue', task_ids='transform_data')
    loaded = ti.xcom_pull(key='loaded_count', task_ids='load_to_mysql')
    top_restaurant = ti.xcom_pull(key='top_restaurant', task_ids='transform_data')
    
    logger.info("=" * 60)
    logger.info("PIPELINE EXECUTION SUMMARY")
    logger.info("=" * 60)
    logger.info(f"Total Orders Extracted: {row_count}")
    logger.info(f"Records Loaded to MySQL: {loaded}")
    logger.info(f"Data Issues Fixed: {errors}")
    logger.info(f"Total Revenue: Rs.{revenue:,.2f}")
    logger.info(f"Top Restaurant: {top_restaurant}")
    logger.info("=" * 60)
    logger.info("Pipeline completed successfully")
    logger.info("=" * 60)
    
    return "Notification sent"

extract_task = PythonOperator(
    task_id='extract_csv',
    python_callable=extract_csv,
    dag=dag,
    doc_md="Extract CSV data from food delivery file"
)

validate_task = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data,
    dag=dag,
    doc_md="Validate and clean data - fix missing values and negatives"
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
    doc_md="Transform data - calculate revenue and aggregate"
)

load_task = PythonOperator(
    task_id='load_to_mysql',
    python_callable=load_to_mysql,
    dag=dag,
    doc_md="Load data to MySQL staging and reporting tables"
)

notify_task = PythonOperator(
    task_id='send_notification',
    python_callable=send_notification,
    dag=dag,
    doc_md="Send completion notification with summary"
)

extract_task >> validate_task >> transform_task >> load_task >> notify_task