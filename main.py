from pandas.core.common import fill_missing_names
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, desc

spark=SparkSession.builder.appName("ecommerce_data_pipelines").getOrCreate()
print("Spark Started Successfully")

customers=spark.read.csv("data/raw/customers.csv",header=True,inferSchema=True)
# customers.show()
# print("total customers:",customers.count())
products=spark.read.csv("data/raw/products.csv",header=True,inferSchema=True)
orders=spark.read.csv("data/raw/orders.csv",header=True,inferSchema=True)
payments=spark.read.csv("data/raw/payments.csv",header=True,inferSchema=True)
delivers=spark.read.csv("data/raw/delivers.csv",header=True,inferSchema=True)
print("===== CUSTOMERS =====")
customers.show()

print("===== PRODUCTS =====")
products.show()

print("===== ORDERS =====")
orders.show()

print("===== PAYMENTS =====")
payments.show()

print("===== DELIVERY =====")
delivers.show()


print("Customers Count :", customers.count())
print("Products Count  :", products.count())
print("Orders Count    :", orders.count())
print("Payments Count  :", payments.count())
print("Delivery Count  :", delivers.count())

print("Customers Schema")
customers.printSchema()

print("Products Schema")
products.printSchema()

print("Orders Schema")
orders.printSchema()

print("Payments Schema")
payments.printSchema()

print("Delivery Schema")
delivers.printSchema()
from pyspark.sql.functions import col, sum

def check_nulls(df, name):
    print(f"\nNull values in {name}")
    df.select([
        sum(col(c).isNull().cast("int")).alias(c)for c in df.columns]).show()

check_nulls(customers,"customers")
check_nulls(products,"products")
check_nulls(orders,"orders")
check_nulls(payments,"payments")
check_nulls(delivers,"delivers")



print("duplicate customers:",customers.count() - customers.dropDuplicates().count())
print("duplicate products:",products.count() - products.dropDuplicates().count())
print("duplicate orders:",orders.count() - orders.dropDuplicates().count())
print("duplicate payments:",payments.count() - payments.dropDuplicates().count())
print("duplicate delivers:",delivers.count() - delivers.dropDuplicates().count())

customers= customers.dropDuplicates()
products= products.dropDuplicates()
orders=orders.dropDuplicates()
payments=payments.dropDuplicates()
delivers=delivers.dropDuplicates()
print("duplicates are removed sucessfully")

customers=customers.na.drop()
products=products.na.drop()
orders=orders.na.drop()
payments=payments.na.drop()
delivers=delivers.na.drop()

print("null are sucessfully removed")



products=products.filter(products.price>0)
print("no negativee prices are there")

from pyspark.sql.functions import trim


customers = customers.withColumn("customer_name", trim(customers.customer_name))

customers = customers.withColumn("email",trim(customers.email))

customers = customers.withColumn("country",trim(customers.country))


print("===== CLEAN CUSTOMERS =====")
customers.show()

print("===== CLEAN PRODUCTS =====")
products.show()

print("=========clean orders=====")
orders.show()


customers.write.mode("overwrite").option("header", True).csv("data/silver/customers")

products.write.mode("overwrite").option("header", True).csv("data/silver/products")

orders.write.mode("overwrite").option("header", True).csv("data/silver/orders")

payments.write.mode("overwrite").option("header", True).csv("data/silver/payments")

delivers.write.mode("overwrite").option("header",True).csv("data/sliver/delvers")

print("Silver Layer Created Successfully")

from pyspark.sql.functions import col
customers_orders=customers.join(orders,customers.customer_id==orders.customer_id,"inner")
print("customers+orders")
customers_orders.show()

customers_orders_products=customers_orders.join(products,customers_orders.product_id==products.product_id,"inner")
print("customers+orders+products")
customers_orders_products.show()

customers_orders_products_payments=customers_orders_products.join(payments,customers_orders_products.payment_id==payments.payment_id,"inner")
print("customers+orders+products+payments")
customers_orders_products_payments.show()

final_dataset=customers_orders_products_payments.join(delivers,customers_orders_products_payments.order_id==delivers.order_id,"inner")
print("customers+orders+products+payments+delivers")
final_dataset.show()


final_dataset.write.mode("overwrite").option("header",True).csv("data/gold/final_dataset")

print("print gold layer created successfully")


from pyspark.sql.functions import sum
final_dataset.select(sum("amount").alias ("total_sales")).show()

final_dataset.groupBy("country").sum("amount").show()

final_dataset.groupBy("product_name").sum("amount").show()

final_dataset.groupBy("payment_method").sum("amount").show()

final_dataset.filter(final_dataset.delivery_status=="Delivered").show()

final_dataset.filter(final_dataset.payment_status=="Pending").show()


final_dataset.groupBy("customer_name").agg(sum("amount"). alias("total_spent")).orderBy(desc("total_spent")).show()

final_dataset.groupBy("product_name").agg(sum("amount").alias("revenue")).show()

final_dataset.groupBy("payment_method").agg(sum("amount").alias("revenue")).show()
from pyspark.sql.functions import count

# final_dataset.groupBy("country").agg(count("order_id").alias("total_orders")).show()


final_dataset.printSchema()

final_dataset = customers_orders_products_payments.join(
    delivers,
    customers_orders_products_payments.order_id == delivers.order_id,
    "inner"
).select(
    customers_orders_products_payments["*"],
    delivers.delivery_id,
    delivers.delivery_status,
    delivers.delivery_date
)

from pyspark.sql.functions import count

final_dataset.groupBy("country").agg(count("order_id").alias("total_orders")).show()

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, rank, dense_rank, desc, sum

customer_sales=final_dataset.groupBy("customer_name").agg(sum("amount").alias("total_spent"))

window_spec = Window.orderBy(desc("total_spent"))

customer_sales.withColumn("dense_rank",dense_rank().over(window_spec)).show()

customer_sales.withColumn("row_num",row_number().over(window_spec)).show()

customer_sales.withColumn("rank",rank().over(window_spec)).show()

top_customers=customer_sales.withColumn("rank",dense_rank().over(window_spec)).show


final_dataset.createOrReplaceTempView("orders")

spark.sql("""select * from orders""").show()

spark.sql("""select sum(amount) AS total_sales from orders""").show()

spark.sql("""select customer_name,sum(amount) AS total_spent from orders
 group By customer_name
 order By total_spent Desc
          """).show()

spark.sql("""select country,sum(amount) AS revenue from orders
group By country
order By revenue Desc
          """).show()
# final_dataset.write.mode("overwrite").parquet("data/gold/final_dataset_parquet")
# print("fnally parquet fle is created")
print(final_dataset.columns)
customers_orders = customers.join(
    orders,
    customers.customer_id == orders.customer_id,
    "inner"
).select(
    customers["*"],
    orders.order_id,
    orders.product_id,
    orders.quantity,
    orders.order_date,
    orders.payment_id
)

customers_orders_products = customers_orders.join(
    products,
    customers_orders.product_id == products.product_id,
    "inner"
).select(
    customers_orders["*"],
    products.product_name,
    products.category,
    products.price
)

customers_orders_products_payments = customers_orders_products.join(
    payments,
    customers_orders_products.payment_id == payments.payment_id,
    "inner"
).select(
    customers_orders_products["*"],
    payments.payment_method,
    payments.payment_status,
    payments.amount
)

final_dataset = customers_orders_products_payments.join(
    delivers,
    customers_orders_products_payments.order_id == delivers.order_id,
    "inner"
).select(
    customers_orders_products_payments["*"],
    delivers.delivery_id,
    delivers.delivery_status,
    delivers.delivery_date
)

final_dataset.write.mode("overwrite").parquet("data/gold/final_dataset_parquet")
print("fnally parquet fle is created")

parquet_df=spark.read.parquet("data/gold/final_dataset_parquet")
parquet_df.show()

final_dataset.cache()
print(final_dataset.is_cached)
final_dataset.unpersist()

final_dataset.write.mode("overwrite").partitionBy("country").parquet("data/gold/partitioned_data")
try:
    final_dataset.write.mode("overwrite").parquet("data/gold/final_dataset")
    print("Data written successfully")
except Exception as e:
    print("Error:", e)

import logging

logging.basicConfig(level=logging.INFO)

logging.info("Reading Customers Data")
logging.info("Reading Products Data")
logging.info("Performing Data Cleaning")
logging.info("Creating Silver Layer")
logging.info("Joining Tables")
logging.info("Creating Gold Layer")
logging.info("Writing Parquet File")
logging.info("ETL Pipeline Completed Successfully")