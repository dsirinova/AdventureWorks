# Databricks notebook source
from pyspark.sql.functions import *
spark.conf.set("spark.sql.ansi.enabled", "false")

# COMMAND ----------

soh = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/SalesOrderHeader.csv", header=True, inferSchema= True)
silver_soh = (
    soh
    .withColumn("SalesOrderID", col("SalesOrderID").cast("int"))
    .withColumn("CustomerID", col("CustomerID").cast("int"))
    .withColumn("TerritoryID", col("TerritoryID").cast("int"))
    .withColumn("OrderDate_ts", to_timestamp(col("OrderDate")))
    .withColumn("DueDate_ts", to_timestamp(col("DueDate")))
    .withColumn("ShipDate_ts", to_timestamp(col("ShipDate")))
    .withColumn("Status", col("Status").cast("int"))
    .withColumn("OnlineOrderFlag", col("OnlineOrderFlag").cast("boolean"))
    .withColumn("SubTotal", col("SubTotal").cast("double"))
    .withColumn("TaxAmt", col("TaxAmt").cast("double"))
    .withColumn("Freight", col("Freight").cast("double"))
    .withColumn("TotalDue", col("TotalDue").cast("double"))
    .filter(col("SalesOrderID").isNotNull() & col("CustomerID").isNotNull() & col("OrderDate_ts").isNotNull())
    .dropDuplicates(["SalesOrderID"])
)
display(silver_soh)
silver_soh.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.SalesOrderHeader")


# COMMAND ----------

sod = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/SalesOrderDetail.csv", header=True, inferSchema= True)
silver_sod = (
    sod
    .withColumn("SalesOrderID", col("SalesOrderID").cast("int"))
    .withColumn("SalesOrderDetailID", col("SalesOrderDetailID").cast("int"))
    .withColumn("OrderQty", col("OrderQty").cast("int"))
    .withColumn("ProductID", col("ProductID").cast("int"))
    .withColumn("UnitPrice", col("UnitPrice").cast("double"))
    .withColumn("LineTotal", col("LineTotal").cast("double"))
    .filter(col("SalesOrderID").isNotNull() & col("SalesOrderDetailID").isNotNull())
    .dropDuplicates(["SalesOrderDetailID"])
)
silver_sod.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.SalesOrderDetail")

# COMMAND ----------

p = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/Product.csv", header=True, inferSchema= True)
silver_prod = (
    p
    .withColumn("ProductID", col("ProductID").cast("int"))
    .withColumn("Name", trim(col("Name")))
    .withColumn("ProductSubcategoryID", col("ProductSubcategoryID").cast("int"))
    .withColumn("StandardCost", col("StandardCost").cast("double"))
    .withColumn("ListPrice", col("ListPrice").cast("double"))
    .withColumn("Size", col("Size").cast("double"))
    .withColumn("Weight", col("Weight").cast("double"))
    .filter(col("ProductID").isNotNull())
    .dropDuplicates(["ProductID"])
)
silver_prod.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.Product")

# COMMAND ----------

c = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/Customer.csv", header=True, inferSchema= True)
silver_c = (
    c
    .withColumn("CustomerID", col("CustomerID").cast("int"))
    .withColumn("TerritoryID", col("TerritoryID").cast("int"))
    .withColumn("PersonID", col("PersonID").cast("int"))
    .withColumn("StoreID", col("StoreID").cast("int"))
    .filter(col("CustomerID").isNotNull())
    .dropDuplicates(["CustomerID"])    
)
silver_c.write.format("delta").mode("overwrite" ).saveAsTable("adventureworks.silver.Customer")

# COMMAND ----------

# DBTITLE 1,Untitled
p = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/Person.csv", header=True, inferSchema= True)
silver_p = (
    p
    .withColumn("BusinessEntityID", col("BusinessEntityID").cast("int"))
    .withColumn("FirstName", trim(col("FirstName")))
    .withColumn("LastName", trim(col("LastName")))
    .withColumn("FullName", concat_ws(" ", col("FirstName"), col("LastName")))  
    .dropDuplicates(["BusinessEntityID"]))

silver_p.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.Person")


# COMMAND ----------

p = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/Store.csv", header=True, inferSchema= True)
silver_st = (
    p
    .withColumn("BusinessEntityID", col("BusinessEntityID").cast("int"))
    .withColumn("Name", trim(col("Name")))
.dropDuplicates(["BusinessEntityID"])
)
silver_st.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.Store")


# COMMAND ----------

cat = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/ProductCategory.csv", header=True, inferSchema= True)
sub = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/ProductSubCategory.csv", header=True, inferSchema= True)
cat.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.ProductCategory")
sub.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.ProductSubCategory")

# COMMAND ----------

terr = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/SalesTerritory.csv", header=True, inferSchema= True)

terr.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.SalesTerritory")

# COMMAND ----------

bea = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/BusinessEntityAddress.csv", header=True, inferSchema= True)
addr = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/Address.csv", header=True, inferSchema= True)
state = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/StateProvince.csv", header=True, inferSchema= True)
silver_state = (
    state
    .withColumn("StateProvinceName", trim(col("Name")))
)
country = spark.read.format("csv").load("/Volumes/adventureworks/bronze/data/CountryRegion.csv", header=True, inferSchema= True)
silver_country = (
    country
    .withColumn("CountryName", trim(col("Name")))
)
silver_country.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.CountryRegion")
silver_state.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.StateProvince")
addr.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.Address")
bea.write.format("delta").mode("overwrite").saveAsTable("adventureworks.silver.BusinessEntityAddress")


# COMMAND ----------

