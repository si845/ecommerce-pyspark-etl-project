# Ecommerce PySpark ETL Project

## Project Overview
This project demonstrates a complete ETL pipeline using PySpark.

### Technologies Used
- Python
- PySpark
- Spark SQL
- Parquet
- Git
- GitHub

## Architecture

Raw Layer (Bronze)
↓
Silver Layer
↓
Gold Layer

## Datasets
- customers.csv
- products.csv
- orders.csv
- payments.csv
- delivers.csv

## ETL Pipeline

### Bronze Layer
- Read CSV files

### Silver Layer
- Remove duplicates
- Remove null values
- Clean data

### Gold Layer
- Join all tables
- Perform aggregations
- Save output as Parquet

## Features
- Data Cleaning
- Data Transformation
- Joins
- Spark SQL
- Window Functions
- Logging
- Parquet Output

## Output
The final dataset contains:
- Customer Details
- Product Details
- Payment Details
- Delivery Details

## Author
Siddu
