#!/usr/bin/env python
# coding: utf-8

# ## Notebook_2
# 
# null

#  # **Preparing data for dimensional ​modeling.**
# # 
# # ​We have here two files called products.dirty.csv and sales.dirty.csv. Files contain:
# # - null values
# # - repetitions
# # - invalid data types

# In[29]:


# Load product and sales data from csv

df_products_raw = spark.read.option("header", True).csv("Files/products.dirty.csv")
df_sales_raw = spark.read.option("header", True).csv("Files/sales.dirty.csv")



# **Displaying the sample data**

# In[30]:


df_products_raw.show(truncate=False)
df_sales_raw.show(truncate=False)


# # **Clean and deduplicate the raw data**
# # 
# # - Remove nulls from critical columns: sales_id, product_id
# # - drop duplicates
# # - cast data types correctly
# # - standardize casing for text fields like category
# # 

# In[31]:


from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType

# Read raw CSV
df_sales_raw = spark.read.option("header", True).csv("Files/sales.dirty.csv")

# Comprehensive Cleaning Transformation
df_sales_clean = (
    df_sales_raw
    .dropDuplicates()
    .withColumn("product_name", F.trim(F.col("product_id")))
    .withColumn("quantity", F.col("quantity").cast(IntegerType()))
    .withColumn("total_amount", F.col("total_amount").cast(DecimalType(10, 2)))
    .filter(
        F.col("product_id").isNotNull() &
        F.col("quantity").isNotNull() & (F.col("quantity") > 0) &
        F.col("total_amount").isNotNull() & (F.col("total_amount") > 0)
    )
    .withColumn("sale_date", F.coalesce(
        F.to_date(F.col("sale_date"), "dd/MM/yyyy"),
        F.to_date(F.col("sale_date"), "MM/dd/yyyy"),
        F.to_date(F.col("sale_date"), "dd-MMM-yy"),
        F.to_date(F.col("sale_date"), "yyyy-MM-dd")
    ))
    .withColumn("customer_email", F.lower(F.trim(F.col("customer_email"))))
    .withColumn("customer_email", F.regexp_replace(F.col("customer_email"), r"\s*\[at\]\s*", "@"))
    .filter(F.col("customer_email").rlike(r"^[\w\.-]+@[\w\.-]+\.\w+$"))
)



# In[32]:


df_sales_clean.show(truncate=False)


# In[33]:


from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

# 1. Read Raw Products Data
df_products_raw = spark.read.option("header", True).csv("Files/products.dirty.csv")

# 2. Fix the merged column header if it loaded as 'product_idcategory'
if "product_idcategory" in df_products_raw.columns:
    df_products_raw = df_products_raw.withColumnRenamed("product_idcategory", "product_id")

# 3. Comprehensive Products Cleaning Transformation
df_products_clean = (
    df_products_raw
    .dropDuplicates()
    
    # Trim identifiers and standardize text casing
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("product_name", F.initcap(F.trim(F.col("product_name"))))
    .withColumn("category", F.initcap(F.trim(F.col("category"))))
    
    # Clean price: strip '$' and replace European decimal ',' with '.'
    .withColumn("price_cleaned", F.regexp_replace(F.col("price"), r"\$", ""))
    .withColumn("price_cleaned", F.regexp_replace(F.col("price_cleaned"), r",", "."))
    .withColumn("price", F.col("price_cleaned").cast(DoubleType()))
    .drop("price_cleaned")
    
    # Clean stock_qty: replace string 'N/A' with NULL and cast to Integer
    .withColumn(
        "stock_qty", 
        F.when(F.trim(F.col("stock_qty")) == "N/A", None)
         .otherwise(F.col("stock_qty"))
         .cast(IntegerType())
    )
    
    # Filter out invalid non-numeric prices AND drop NULL stock quantities
    .filter(F.col("price").isNotNull() & F.col("stock_qty").isNotNull())
)

# 4. Save to Lakehouse Delta Table
df_products_clean.write.format("delta").mode("overwrite").saveAsTable("products_clean")

# Preview results


# In[34]:


df_products_clean.show(truncate=False)


# ## <mark>****Conform both fact and dimension data** **</mark>

# In[36]:


#Generate a Surrogate Key (product_sk) and add SCD Type 2 tracking metadata
dim_product_scd2 = (
    df_products_clean
    .withColumn("product_biz_key", F.col("product_id"))
    # Generate deterministic Surrogate Key hash based on natural key and attributes
    .withColumn("product_sk", F.sha2(F.concat_ws("||", F.col("product_id"), F.col("price"), F.col("category")), 256))
    # SCD Type 2 Metadata Columns
    .withColumn("effective_date", F.to_date(F.lit("2026-01-01")))  # Initial load start date
    .withColumn("end_date", F.to_date(F.lit("9999-12-31")))        # Open-ended future date
    .withColumn("is_current", F.lit(True))                         # Active record flag
    .select(
        "product_sk",
        "product_biz_key",
        "product_name",
        "category",
        "price",
        "stock_qty",
        "effective_date",
        "end_date",
        "is_current"
    )
)

# Save SCD Type 2 Dimension Table
dim_product_scd2.write.format("delta").mode("overwrite").saveAsTable("dim_product")


# In[37]:


# Save SCD Type 2 Dimension Table
dim_product_scd2.write.format("delta").mode("overwrite").saveAsTable("dim_product")


# ### **Join the clean datasets to produce a star schema compatible fact table**

# In[45]:


fact_sales_scd2 = (
    df_sales_clean
    .alias("s")
    .join(
        dim_product_scd2.alias("d"),
        (F.col("s.product_id") == F.col("d.product_biz_key")) &
        (F.col("s.sale_date") >= F.col("d.effective_date")) &
        (F.col("s.sale_date") <= F.col("d.end_date")),
        how="inner" # Inner join enforces referential integrity
    )
    .select(
        F.col("s.sale_id"),
        F.col("d.product_sk"),        # Surrogate key mapped to dimension historical version
        F.col("s.product_id").alias("product_biz_key"),
        F.col("s.quantity"),
        F.col("s.total_amount"),
        F.col("s.sale_date"),
        F.col("s.customer_email")
    )
)

# Save Conformed Fact Table
fact_sales_scd2.write.format("delta").mode("overwrite").saveAsTable("fact_sales")


# In[46]:


fact_sales_scd2.show()


# In[47]:


print("=== CONFORMED SCD TYPE 2 DIMENSION: dim_product ===")
display(spark.table("dim_product"))

print("=== CONFORMED STAR SCHEMA FACT TABLE: fact_sales ===")
display(spark.table("fact_sales"))


# 
