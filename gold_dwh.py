# Databricks notebook source
from pyspark.sql.functions import *
spark.conf.set("spark.sql.ansi.enabled", "false")

# COMMAND ----------

soh = spark.table("adventureworks.silver.salesorderheader")
sod = spark.table("adventureworks.silver.salesorderdetail")
fact_sales = (
sod.join(soh.select("SalesOrderID","CustomerID","TerritoryID","OrderDate_ts","Status","OnlineOrderFlag","TotalDue"), on="SalesOrderID", how="inner")
.withColumn("order_date", to_date(col("OrderDate_ts")))
.select(
  col("SalesOrderID").alias("order_id"),
  col("SalesOrderDetailID").alias("order_detail_id"),
  col("order_date"),
  col("CustomerID").alias("customer_id"),
  col("TerritoryID").alias("territory_id"),
  col("ProductID").alias("product_id"),
  col("OrderQty").alias("quantity"),
  col("UnitPrice").alias("unit_price"),
  col("UnitPriceDiscount").alias("discount"),
  col("LineTotal").alias("line_total"),
  col("Status").alias("order_status"),
  col("OnlineOrderFlag").alias("online_flag")
  )
)
fact_orders = (
  soh.select(
    col("SalesOrderID").alias("order_id"),
    to_date(col("OrderDate_ts")).alias("order_date"),
    col("CustomerID").alias("customer_id"),
    col("TerritoryID").alias("territory_id"),
    col("Status").alias("order_status"),
    col("OnlineOrderFlag").alias("online_flag"),
    to_date(col("DueDate_ts")).alias("due_date"),
    to_date(col("ShipDate_ts")).alias("ship_date"),
    col("SubTotal").alias("subtotal"),
    col("TaxAmt").alias("tax_amount"),
    col("Freight").alias("freight"),
    col("TotalDue").alias("total_due")
  )
)

fact_sales.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.fact_sales")
fact_orders.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.fact_orders")


# COMMAND ----------

prod = spark.table("adventureworks.silver.product")
sub = spark.table("adventureworks.silver.productsubcategory").select(col("ProductSubcategoryID").cast("int").alias("ProductSubcategoryID"), trim(col("Name")).alias("SubCategoryName"), col("ProductCategoryID").cast("int").alias("ProductCategoryID"))
cat = spark.table("adventureworks.silver.productcategory").select(col("ProductCategoryID").cast("int").alias("ProductCategoryID"), trim(col("Name")).alias("CategoryName"))

dim_product = (prod.join(sub, how = 'left', on = "ProductSubcategoryID").join(cat, how = "left", on ="ProductCategoryID").select(
    col("ProductID").alias("product_id"),
    trim(col("Name")).alias("product_name"),
    trim(col("CategoryName")).alias("category_name"),
    trim(col("SubCategoryName")).alias("sub_category_name"),
    col("StandardCost").alias("standard_cost"),
    col("ListPrice").alias("list_price")
))
dim_product.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.dim_product")

# COMMAND ----------

# DBTITLE 1,Cell 4
cust = spark.table("adventureworks.silver.customer")
person = spark.table("adventureworks.silver.person")
store = spark.table("adventureworks.silver.store")
dim_customer = (
  cust.join(person, cust.PersonID == person.BusinessEntityID, "left").join(store, cust.StoreID == store.BusinessEntityID, "left")
  .withColumn("customer_name", when(col("FullName").isNotNull(), col("FullName")).otherwise(col("Name")))
  .withColumn("business_entity_id", coalesce(col("PersonID"), col("StoreID")).cast("int"))
  .select(
    col("CustomerID").alias("customer_id"),
    col("customer_name"),
    col("TerritoryID").alias("territory_id"),
    col("business_entity_id"),
  )
)
dim_customer.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.dim_customer")

# COMMAND ----------

orders = spark.table("adventureworks.gold.fact_sales")
dim_date = (
    orders.select(col("order_date").alias("date"))
    .dropDuplicates(["date"])
  .select(
    col("date"),
    year("date").alias("year"),
    month("date").alias("month"),
    date_format("date", "MMMM").alias("month_name"),
    dayofmonth("date").alias("day"),
    quarter("date").alias("quarter"),
    date_format("date", "E").alias("day_name"),
    when(dayofweek("date").isin(1,7), lit(True)).otherwise(lit(False)).alias("is_weekend")
  
)
)
dim_date.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.dim_date")


# COMMAND ----------

terr = spark.table("adventureworks.silver.salesterritory")
dim_territory = (
    terr.select(
        col("TerritoryID").alias("territory_id"),
        col("Name").alias("territory_name"),
        col("CountryRegionCode").alias("country_region_code"),
        col("Group").alias("territory_group"),
    )
    .dropDuplicates(["territory_id"])
    
)
dim_territory.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.dim_territory")


# COMMAND ----------

# DBTITLE 1,Untitled
from pyspark.sql.window import Window
cust = spark.table("adventureworks.gold.dim_customer")
bea = (spark.table("adventureworks.silver.businessentityaddress")
       .select(col("BusinessEntityID").cast("int").alias("business_entity_id"),
        col("AddressID").cast("int").alias("address_id"),
        col("AddressTypeID").cast("int").alias("address_type_id"),
        col("ModifiedDate").alias("bea_modified_date"))
       )
addr = (spark.table("adventureworks.silver.address")
        .select(
        col("AddressID").cast("int").alias("address_id"),
        trim(col("City")).alias("city"),
        col("StateProvinceID").cast("int").alias("state_province_id")
        ))
sp = (spark.table("adventureworks.silver.stateprovince")
          .select(
        col("StateProvinceID").cast("int").alias("state_province_id"),
        trim(col("Name")).alias("state"),
        trim(col("CountryRegionCode")).alias("country_region_code")
    ))
cr = (spark.table("adventureworks.silver.countryregion")
          .select(
        trim(col("CountryRegionCode")).alias("country_region_code"),
        trim(col("Name")).alias("country")
    ))
bea_cust = bea.join(cust, on="business_entity_id", how="inner")
w = Window.partitionBy("business_entity_id").orderBy(
    col("address_type_id").asc_nulls_last(),
    col("bea_modified_date").desc_nulls_last(),
    col("address_id").asc_nulls_last()
)
display(w)
primary_addr = (
    bea_cust
    .withColumn("rn", row_number().over(w))
    .filter(col("rn") == 1)
    .drop("rn")
)

dim_geography = (
    bea_cust
    .join(addr, on = "address_id", how = "left")
    .join(sp, on = "state_province_id", how = "left")
    .join(cr, on = "country_region_code", how = "left")
    .select(
        col("business_entity_id"),
        col("address_id"),
        col("city"),
        col("state"),
        col("country"),
        col("country_region_code")
    )
)
dim_geography.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.dim_geography")



# COMMAND ----------

# DBTITLE 1,Drop Delta Table
# Drop a Delta table from the gold layer
# Replace 'table_name' with the actual table you want to drop, e.g. 'adventureworks.gold.fact_sales'
# spark.sql("DROP TABLE adventureworks.gold.dim_geography")

# COMMAND ----------

