# E-Commerce Customer Behavior Analysis

## Repository Outline
```
1. README.md - General overview of the project
2. P2M3_ahmad_mustofa_zakariya_DAG.py - Airflow DAG script containing ETL pipeline 
   (Extract from PostgreSQL, Data Cleaning, Load to Elasticsearch)
3. P2M3_ahmad_mustofa_zakariya_GX.ipynb - Python Notebook for data validation using Great Expectations
4. P2M3_ahmad_mustofa_zakariya_data_raw.csv - Raw dataset originally obtained from Kaggle
5. P2M3_ahmad_mustofa_zakariya_data_clean.csv - Cleaned dataset ready for analysis
6. /Images - Folder contain 8 data visualization images
7. P2M3_ahmad_mustofa_zakariya_ddl.txt - URL, SQL Query for DDL and DML
8. P2M3_ahmad_mustofa_zakariya_conceptual.txt - Conceptual problems and answer 

```

## Problem Background
In the current sluggish economic climate, customers have become more cautious in their spending. As a result, the marketing division continuously seeks breakthroughs to maintain or increase customer purchasing power and retention. Therefore, an analysis of customer behavior is needed to support more targeted marketing decision-making.

As a Data Analyst at Shopee, this project analyzes customer characteristics and purchasing patterns based on discount usage and membership tiers. Beyond identifying patterns, this project also provides actionable marketing recommendations for the Marketing and CRM divisions to help maintain and improve customer purchasing power and retention.

**Target Users:**
- Marketing Division at Shopee
- CRM (Customer Relationship Management) Division at Shopee

## Project Output
- **Airflow DAG** with 3 automated tasks: Extract from PostgreSQL → Data Cleaning → Load to Elasticsearch, scheduled every Saturday at     09:10, 09:20, and 09:30 AM
- **Kibana Dashboard** containing 6 visualizations and business insights for the Marketing and CRM divisions
- **Great Expectations Notebook** containing 7 data validation expectations to ensure data quality

## Data
- **Source:** [E-Commerce Customer Behavior Dataset - Kaggle](https://www.kaggle.com/datasets/uom190346a/e-commerce-customer-behavior-dataset)
- **Total rows:** 350 (raw) → 348 (after cleaning)
- **Total columns:** 11
- **Missing values:** 2 rows in `Satisfaction Level` column (handled with dropna)
- **Duplicate rows:** None
- **Columns:** Customer ID, Gender, Age, City, Membership Type, Total Spend, Items Purchased, Average Rating, Discount Applied, Days Since Last Purchase, Satisfaction Level

## Method
This project implements an **ETL (Extract, Transform, Load)** pipeline using Apache 
Airflow with the following steps:
1. **Extract** - Fetch raw data from PostgreSQL database
2. **Transform** - Data cleaning including column normalization (snake_case), 
   handling missing values, and removing duplicates
3. **Load** - Post cleaned data to Elasticsearch using bulk indexing
4. **Validate** - Data quality validation using Great Expectations with 7 expectations
5. **Visualize** - Exploratory Data Analysis (EDA) using Kibana dashboard with 6 interactive visualizations

## Stacks
- **Languages:** Python
- **Containerization:** Docker
- **Workflow Orchestration:** Apache Airflow 2.3.4
- **Database:** PostgreSQL 13
- **Search & Analytics Engine:** Elasticsearch 7.13.0
- **Data Visualization:** Kibana 7.13.0
- **Data Validation:** Great Expectations
- **Python Libraries:** pandas, psycopg2, elasticsearch-py, great-expectations, airflow, datetime

## Reference
- [E-Commerce Customer Behavior Dataset](https://www.kaggle.com/datasets/uom190346a/e-commerce-customer-behavior-dataset)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Elasticsearch Python Client](https://www.elastic.co/guide/en/elasticsearch/client/python-api/current/index.html)
- [Great Expectations Documentation](https://docs.greatexpectations.io/)
- Kotler, P., & Keller, K. L. (2016). Marketing Management (15th ed.). Pearson.
- McKinsey & Company (2021). The value of getting personalization right.
- Bain & Company. The Economics of E-Loyalty.