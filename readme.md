## NYC Taxi PySpark Learner Project

## Overview

- This project demonstrates fundamental PySpark data processing techniques using open NYC taxi trip data. It covers:
- Loading and inspecting distributed datasets in PySpark
- Selecting, filtering, and aggregating columns with the DataFrame API
- Modifying data using transformations (withColumn, when)
- Exporting results to disk (CSV/Parquet)
- Running and debugging PySpark scripts in a Linux/WSL environment

## Structure
- **pyspark_nyctaxi.py**: Complete script for loading yellow taxi data, exploring schema and transforming/aggregating columns.
- **requirements.txt**: List of required packages and dependencies.

## Sample Data
Download a sample NYC yellow taxi trip data file (CSV or Parquet) from an open source, such as Kaggle or the official NYC TLC Open Data portal.

https://github.com/DataTalksClub/nyc-tlc-data/releases/tag/yellow

## How to Run
1. **Install dependencies**  
   ```bash
   pip install -r requirements.txt

