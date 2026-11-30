import os

from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

TABLE_PATH = f"s3a://{BUCKET}/raw/order_items"

#Смысл такой: в order_items нет колонки с датой, по которой можно выбрать окно.
#Строка связана только с order_id, а дата заказа лежит в orders. Поэтому «последние 3 дня» по самой таблице не выбрать, и её перечитываем целиком

query = """
SELECT order_id, product_id, quantity, unit_price, discount_amount FROM public.order_items
"""

df = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

(
    df.write
    .format("parquet")
    .mode("overwrite")
    .save(TABLE_PATH)
)

print(f"Сохранено: {TABLE_PATH}")
