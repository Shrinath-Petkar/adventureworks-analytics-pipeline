# AdventureWorks Analytics Pipeline
### End-to-End Azure Analytics Pipeline | Databricks + Synapse + Power BI

![Azure](https://img.shields.io/badge/Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Synapse](https://img.shields.io/badge/Azure%20Synapse-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)

---

## Project Overview

An end-to-end analytics solution on Microsoft Azure using the **AdventureWorks** dataset, processing 8 domain entities through a full Medallion Architecture stack — from raw CSV ingestion to an executive Power BI dashboard, bridging data engineering with analytics delivery.

---

## Architecture

```
+------------------------------------------------------------------+
|                         DATA SOURCE                              |
|         AdventureWorks CSV Files (8 domain entities)             |
|   Sales | Customers | Products | Categories | Subcategories      |
|              Returns | Territories | Calendar                    |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                       BRONZE LAYER                               |
|                   Azure Data Lake Gen2                           |
|                                                                  |
|   Raw CSV files landed into ADLS Gen2                            |
|   OAuth authentication via Service Principal                     |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                       SILVER LAYER                               |
|                   Azure Databricks (PySpark)                     |
|                                                                  |
|   Calendar  — Month/Year extraction                              |
|   Customers — Full name construction                             |
|   Products  — SKU/Name normalization via string split            |
|   Sales     — Timestamp casting, regex replace, derived cols     |
|   Parquet output to ADLS Gen2 Silver container                   |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                        GOLD LAYER                                |
|             Azure Synapse Analytics (Serverless SQL)             |
|                                                                  |
|   Gold schema views via OPENROWSET on Silver Parquet             |
|   External tables with Snappy-compressed Parquet format          |
|   Database Scoped Credentials + Managed Identity                 |
+------------------------------+-----------------------------------+
                               |
                               v
+------------------------------------------------------------------+
|                       VISUALIZATION                              |
|                         Power BI                                 |
|            Executive Dashboard (Gold_ExecDashboard)              |
+------------------------------------------------------------------+
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Cloud Platform | Microsoft Azure |
| Data Processing | Azure Databricks + PySpark |
| Storage | Azure Data Lake Storage Gen2 |
| Gold Layer | Azure Synapse Analytics (Serverless SQL Pool) |
| Query Engine | OPENROWSET |
| File Format | Parquet (Snappy compressed) |
| Security | Managed Identity + Database Scoped Credentials |
| Visualization | Power BI Desktop |
| Language | Python (PySpark) + T-SQL |

---

## Project Structure

```
adventureworks-analytics-pipeline/
│
├── Silver_Layer.py                  # PySpark transformations for all 8 entities
├── Create_Schema.sql                # Gold schema creation in Synapse
├── Create_Master_Key.sql            # Master key for credential security
├── Create_External_Table.sql        # External data sources + external tables
├── Create_Views_Gold.sql            # Gold views via OPENROWSET
├── Gold_ExecDashboard.pbix          # Power BI executive dashboard
├── .gitignore
├── LICENSE
└── README.md
```

---

## Pipeline Layers

### Silver Layer — PySpark Transformations

| Dataset | Key Transformations |
|---|---|
| Calendar | Month and Year extraction from Date column |
| Customers | Full name construction using concat_ws |
| Products | SKU prefix extraction, product name normalization via string split |
| Sales | Timestamp casting, order number regex replace (S→T), derived multiply column |
| Returns | Schema cleanup, Parquet write |
| Territories | Schema cleanup, Parquet write |

### Gold Layer — Azure Synapse Serverless SQL

| Object | Type | Description |
|---|---|---|
| gold.calendar | View | OPENROWSET on Silver Calendar Parquet |
| gold.customers | View | OPENROWSET on Silver Customers Parquet |
| gold.products | View | OPENROWSET on Silver Products Parquet |
| gold.sales | View | OPENROWSET on Silver Sales Parquet |
| gold.returns | View | OPENROWSET on Silver Returns Parquet |
| gold.subcat | View | OPENROWSET on Silver Subcategories Parquet |
| gold.territories | View | OPENROWSET on Silver Territories Parquet |
| gold.extsales | External Table | Exported from gold.sales to Gold container |

---

## Security Architecture

| Component | Method |
|---|---|
| ADLS Access | Service Principal + OAuth |
| Synapse to ADLS | Managed Identity (passwordless) |
| Credential Storage | Database Scoped Credential |
| External Data Source | Blob endpoint with scoped credential |

---

## Key Design Decisions

| Decision | Reason |
|---|---|
| OPENROWSET for Gold views | Eliminates data duplication — queries Parquet directly |
| Managed Identity for Synapse | Passwordless auth — production security standard |
| Snappy compression for Parquet | Optimal balance of compression ratio and query speed |
| Serverless SQL Pool | Pay-per-query — cost efficient for analytics workloads |

---

## Author

**Shrinath Petkar**
- LinkedIn: www.linkedin.com/in/shrinath-petkar
- GitHub: https://github.com/Shrinath-Petkar
