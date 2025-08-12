# Airflow CSV Processing DAG with Machine Learning

This project demonstrates an Apache Airflow DAG that processes CSV files and incorporates machine learning using scikit-learn. The workflow generates random numbers, sorts them, and uses a Random Forest classifier to predict if each number is above or below the median.

## Features

- Random number generation and CSV file creation
- CSV file sorting
- Machine learning processing using Random Forest
- Docker-based Airflow setup

## Prerequisites

- Docker
- Docker Compose

## Project Structure

```
.
├── dags/
│   └── csv_processing_dag.py    # Main DAG file
├── data/                        # Directory for CSV files
├── docker-compose.yaml          # Docker Compose configuration
├── Dockerfile                   # Custom Airflow image
├── requirements.txt             # Python dependencies
└── README.md                    # Project documentation
```

## Setup and Installation

1. Clone the repository:
   ```bash
   git clone <your-repository-url>
   cd <repository-name>
   ```

2. Create the data directory:
   ```bash
   mkdir data
   ```

3. Start the Airflow services:
   ```bash
   docker compose up -d
   ```

4. Access the Airflow web interface:
   - URL: http://localhost:8080
   - Username: admin
   - Password: admin

## DAG Workflow

1. **Generate Random CSV**: Creates 100 random numbers between 1 and 1000
2. **Wait**: Simulates a 20-second delay
3. **Sort CSV**: Sorts the numbers in ascending order
4. **ML Processing**: Uses Random Forest to classify numbers as above/below median

## Output Files

The DAG generates three CSV files in the `data` directory:
- `random_numbers.csv`: Original random numbers
- `sorted_numbers.csv`: Sorted numbers
- `ml_processed_numbers.csv`: Numbers with ML predictions

## License

MIT License 