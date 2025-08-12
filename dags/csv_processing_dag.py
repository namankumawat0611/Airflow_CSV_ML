from datetime import datetime, timedelta
import random
import pandas as pd
import time
import numpy as np
from sklearn.ensemble import RandomForestClassifier
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_random_csv():
    # Generate 100 random integers between 1 and 1000
    random_numbers = [random.randint(1, 1000) for _ in range(100)]
    
    # Create a DataFrame and save to CSV
    df = pd.DataFrame({'numbers': random_numbers})
    df.to_csv('data/random_numbers.csv', index=False)
    print("CSV file generated successfully!")

def wait_20_seconds():
    print("Waiting for 20 seconds...")
    time.sleep(20)
    print("Wait completed!")

def sort_csv():
    # Read the CSV file
    df = pd.read_csv('data/random_numbers.csv')
    
    # Sort the numbers in ascending order
    df_sorted = df.sort_values('numbers')
    
    # Save the sorted data to a new CSV
    df_sorted.to_csv('data/sorted_numbers.csv', index=False)
    print("CSV file sorted successfully!")

def process_with_ml():
    # Read the sorted CSV file
    df = pd.read_csv('data/sorted_numbers.csv')
    
    # Calculate median
    median = df['numbers'].median()
    
    # Create features (we'll use the number itself and its position in the sequence)
    X = np.column_stack((df['numbers'].values, np.arange(len(df))))
    
    # Create labels (1 for above median, 0 for below or equal to median)
    y = (df['numbers'] > median).astype(int)
    
    # Train a Random Forest model
    model = RandomForestClassifier(n_estimators=10, random_state=42)
    model.fit(X, y)
    
    # Make predictions
    predictions = model.predict(X)
    
    # Add predictions to the dataframe
    df['above_median'] = predictions
    
    # Save the results
    df.to_csv('data/ml_processed_numbers.csv', index=False)
    print("ML processing completed successfully!")
    
    # Print some statistics
    print(f"Total numbers processed: {len(df)}")
    print(f"Numbers above median: {sum(predictions)}")
    print(f"Numbers below or equal to median: {len(df) - sum(predictions)}")

with DAG(
    'csv_processing_dag',
    default_args=default_args,
    description='A DAG to process CSV files with ML',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    generate_csv = PythonOperator(
        task_id='generate_random_csv',
        python_callable=generate_random_csv,
    )

    wait_task = PythonOperator(
        task_id='wait_20_seconds',
        python_callable=wait_20_seconds,
    )

    sort_csv_task = PythonOperator(
        task_id='sort_csv',
        python_callable=sort_csv,
    )

    ml_task = PythonOperator(
        task_id='process_with_ml',
        python_callable=process_with_ml,
    )

    # Set up the task dependencies
    generate_csv >> wait_task >> sort_csv_task >> ml_task 