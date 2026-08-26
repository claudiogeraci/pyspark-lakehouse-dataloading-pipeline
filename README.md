# pyspark-lakehouse-dataloading-pipeline
PySpark data pipeline in Microsoft Fabric. Preparation of data for loading into a dimensional model


STEP 1
Preparing data for dimensional ​modeling.
​We have two files called products.dirty.csv and sales.dirty.csv. Files contain:
- null values
- repetitions
- invalid data types

  
STEP 2
Clean and deduplicate the raw data
- Remove nulls from critical columns: sales_id, product_id
- drop duplicates
- cast data types correctly
- standardize casing for text fields like category


STEP 3
**Conform both fact and dimension data **

STEP 4


### **Join the clean datasets to produce a star schema compatible fact table**
