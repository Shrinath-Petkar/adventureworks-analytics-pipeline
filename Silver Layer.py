# Databricks notebook source
from pyspark.sql.functions import * 
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC # **Silver Layer Script**

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Data Access Using App**

# COMMAND ----------

spark.conf.set("fs.azure.account.auth.type.<storage-account>.dfs.core.windows.net", "OAuth")

spark.conf.set(
  "fs.azure.account.oauth.provider.type.<storage-account>.dfs.core.windows.net",
  "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
)

spark.conf.set(
  "fs.azure.account.oauth2.client.id.<storage-account>.dfs.core.windows.net",
  "<client-id>"
)

spark.conf.set(
  "fs.azure.account.oauth2.client.secret.<storage-account>.dfs.core.windows.net",
  "<client-secret>"
)

spark.conf.set(
  "fs.azure.account.oauth2.client.endpoint.<storage-account>.dfs.core.windows.net",
  "https://login.microsoftonline.com/<tenant-id>/oauth2/token"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Data Loading**

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Reading Data**

# COMMAND ----------

display(dbutils.fs.ls("abfss://bronze@awprojectdata01.dfs.core.windows.net/"))

# COMMAND ----------

df_cal = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Calendar')

# COMMAND ----------

df_cus = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Customers')

# COMMAND ----------

df_procat = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Product_Categories')

# COMMAND ----------

df_pro = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Products')

# COMMAND ----------

df_ret = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Returns')

# COMMAND ----------

df_sales = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Sales*')

# COMMAND ----------

df_ter = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/AdventureWorks_Territories')

# COMMAND ----------

df_subcat = spark.read.format('csv')\
            .option("header",True)\
            .option("inferSchema",True)\
            .load('abfss://bronze@awprojectdata01.dfs.core.windows.net/Product_Subcategories')

# COMMAND ----------

# MAGIC %md
# MAGIC # **TRANSFORMATIONS**

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Calender Transformations**

# COMMAND ----------

df_cal.display()

# COMMAND ----------

df_cal = df_cal.withColumn('Month' , month(col('Date')))\
                .withColumn('Year' , year(col('Date')))
df_cal.display()

# COMMAND ----------

df_cal.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_Calender")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Customers Transformations**

# COMMAND ----------

df_cus.display()

# COMMAND ----------

df_cus.withColumn("fullName" , concat(col('prefix') , lit(' ') , col('FirstName') , lit(' ') , col('LastName'))).display()

# COMMAND ----------

df_cus = df_cus.withColumn("fullName" , concat_ws(' ' , col('prefix') , col('FirstName') , col('LastName')))

# COMMAND ----------

df_cus.display()

# COMMAND ----------

df_cus.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_Customers")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Product_Categories Transformations**

# COMMAND ----------

df_subcat.display()

# COMMAND ----------

df_subcat.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_SubCategories")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Products Transformations**

# COMMAND ----------

df_pro.display()

# COMMAND ----------

df_pro = df_pro.withColumn("ProductSKU" , split(col('ProductSKU') , '-').getItem(0))\
                .withColumn("ProductName" , split(col('ProductName') , ' ').getItem(0))

# COMMAND ----------

df_pro.display()

# COMMAND ----------

df_pro.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_Products")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Returns Transformations**

# COMMAND ----------

df_ret.display()

# COMMAND ----------

df_ret.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_Returns")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Territories Transformations**

# COMMAND ----------

df_ter.display()

# COMMAND ----------

df_ter.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_Territories")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ##  **Sales Transformations**

# COMMAND ----------

df_sales.display()


# COMMAND ----------

df_sales = df_sales.withColumn('StockDate' , to_timestamp('StockDate'))

# COMMAND ----------

df_sales = df_sales.withColumn('OrderNumber' , regexp_replace(col("OrderNumber") , 'S' , 'T'))

# COMMAND ----------

df_sales = df_sales.withColumn('multiply' ,col("OrderLineItem") * col("OrderQuantity"))

# COMMAND ----------

df_sales.display()

# COMMAND ----------

df_sales.write.format("parquet")\
            .mode('append')\
            .option("path" , "abfss://silver@awprojectdata01.dfs.core.windows.net/AdventureWorks_Sales")\
            .save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Sales Analysis**

# COMMAND ----------

df_sales.groupBy('OrderDate').agg(count("OrderNumber").alias('total_order')).display()

# COMMAND ----------

df_procat.display()

# COMMAND ----------

df_ter.display()

# COMMAND ----------

