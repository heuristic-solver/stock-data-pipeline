from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.exceptions import AirflowException
import os
import sys

# Add scripts directory to Python path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../scripts'))

try:
    from fetch_stock_data import YahooStockPipeline
    print("Successfully imported YahooStockPipeline")
except ImportError as e:
    print(f"✗ Import error: {e}")
    raise

def run_stock_pipeline():
    """Execute the stock data pipeline."""
    try:
        print("Starting Yahoo Finance Stock Pipeline...")
        
        pipeline = YahooStockPipeline()
        success = pipeline.run_pipeline()
        
        if success:
            print("Pipeline executed successfully")
        else:
            print("Pipeline completed but no new data was inserted")
            
        
    except Exception as e:
        raise AirflowException(f"Pipeline failed: {str(e)}")

def test_connection():
    """Test connections."""
    try:
        print("Testing pipeline configuration...")
        
        # Test environment variables
        symbols = os.getenv('STOCK_SYMBOLS', 'Not set')
        db_name = os.getenv('POSTGRES_DB', 'Not set')
        
        print(f"Stock symbols: {symbols}")
        print(f"Database: {db_name}")
        
        # Create pipeline object (tests initialization)
        pipeline = YahooStockPipeline()
        print("Pipeline initialized successfully")
        
        print("All tests passed")
        
    except Exception as e:
        raise AirflowException(f"Connection test failed: {str(e)}")

# Define the DAG
default_args = {
    'owner': 'stock_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'yahoo_stock_pipeline',
    default_args=default_args,
    description='Fetch stock data from Yahoo Finance',
    schedule_interval='0 20 * * 1-5',  # Weekdays at 8 PM UTC
    catchup=False,
    tags=['stock', 'yahoo', 'finance'],
) as dag:
    
    start = DummyOperator(task_id='start')
    
    test_task = PythonOperator(
        task_id='test_connections',
        python_callable=test_connection,
        dag=dag,
    )
    
    run_task = PythonOperator(
        task_id='run_pipeline',
        python_callable=run_stock_pipeline,
        dag=dag,
    )
    
    end = DummyOperator(task_id='end')
    
    # Task dependencies
    start >> test_task >> run_task >> end