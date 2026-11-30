import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
parser.add_argument("--run-id", required=True)
parser.add_argument("--log-file", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

results = []


def write(line):
    print(line, flush=True)
    with open(args.log_file, "a") as f:
        f.write(line + "\n")


def check(name, fn):
    try:
        details = fn()
        write(f"{datetime.now():%Y-%m-%d %H:%M:%S} run_id={args.run_id} load_date={args.load_date} PASS {name} {details or ''}".rstrip())
        results.append(True)
    except Exception as e:
        write(f"{datetime.now():%Y-%m-%d %H:%M:%S} run_id={args.run_id} load_date={args.load_date} FAIL {name} {e}")
        results.append(False)


def win(df, col):
    return df.filter((F.col(col) >= start_date) & (F.col(col) < load_date))


def read(path):
    return spark.read.parquet(f"s3a://{BUCKET}/{path}")


def raw_orders_window():
    return win(read("raw/orders"), "order_created_dt")


def raw_payments_window():
    df = read("raw/payments")
    return df.filter(((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date)) | F.col("paid_dt").isNull())


def check_raw_orders():
    df = win(read("raw/orders"), "order_created_dt")
    dups = df.groupBy("order_id", "order_created_dt").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты order_id: {dups}"
    n = df.count()
    assert n > 0, "окно пустое"
    return f"строк за окно: {n}"


def check_raw_payments():
    df = raw_payments_window()
    dups = df.groupBy("payment_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты payment_id: {dups}"
    pending = read("raw/payments").filter(F.col("paid_dt").isNull()).count()
    assert pending > 0, "pending-платежи потеряны"
    return f"строк за окно + pending: {df.count()}, pending: {pending}"


def check_stg_orders():
    df = read("staging/stg_orders")
    assert len(df.columns) == 7, f"колонок {len(df.columns)}, ожидалось 7"
    dt = dict(df.dtypes)
    assert dt["order_date"] == "date", f"order_date: {dt['order_date']}"
    assert dt["is_test_order"] == "boolean", f"is_test_order: {dt['is_test_order']}"
    w = win(df, "order_date")
    n_src = raw_orders_window().count()
    assert w.count() == n_src, f"stg={w.count()} raw={n_src}"
    dups = w.groupBy("order_id", "order_date").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, order_date): {dups}"
    return f"строк за окно: {w.count()}"


def check_stg_payments():
    df = read("staging/stg_payments")
    assert len(df.columns) == 7, f"колонок {len(df.columns)}, ожидалось 7"
    dt = dict(df.dtypes)
    assert dt["is_refund"] == "boolean", f"is_refund: {dt['is_refund']}"
    assert dt["paid_dt"] == "date", f"paid_dt: {dt['paid_dt']}"
    w = df.filter(((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date)) | F.col("paid_dt").isNull())
    n_src = raw_payments_window().count()
    assert w.count() == n_src, f"stg={w.count()} raw={n_src}"
    dups = w.groupBy("payment_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты payment_id: {dups}"
    return f"строк за окно + pending: {w.count()}"


def check_int():
    df = read("intermediate/int_orders_with_payments")
    assert len(df.columns) == 16, f"колонок {len(df.columns)}, ожидалось 16"
    w = win(df, "order_date")
    n_src = win(read("staging/stg_orders"), "order_date").count()
    assert w.count() == n_src, f"int={w.count()} stg_orders={n_src}"
    dups = w.groupBy("order_id", "order_date").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, order_date): {dups}"
    bad_net = w.filter(F.col("net_paid_amount") != F.col("paid_amount") - F.col("refunded_amount")).count()
    assert bad_net == 0, f"net_paid_amount не сходится у строк: {bad_net}"
    bad_none = w.filter(
        (F.col("successful_payments_count") == 0)
        & ((F.col("paid_amount") != 0) | F.col("first_paid_at").isNotNull() | F.col("is_confirmed"))
    ).count()
    assert bad_none == 0, f"заказы без платежей с ненулевыми полями: {bad_none}"
    return f"строк за окно: {w.count()}"


def check_fct():
    df = read("marts/fct_orders")
    assert len(df.columns) == 12, f"колонок {len(df.columns)}, ожидалось 12"
    w = win(df, "order_date")
    n_expected = win(read("intermediate/int_orders_with_payments"), "order_date") \
        .filter(F.col("is_test_order") == False).count()
    assert w.count() == n_expected, f"fct={w.count()} ожидалось {n_expected}"
    dups = w.groupBy("order_id", "order_date").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, order_date): {dups}"
    return f"строк за окно: {w.count()}"


check("raw_orders", check_raw_orders)
check("raw_payments", check_raw_payments)
check("stg_orders", check_stg_orders)
check("stg_payments", check_stg_payments)
check("int_orders_with_payments", check_int)
check("fct_orders", check_fct)

failed = results.count(False)
write(f"{datetime.now():%Y-%m-%d %H:%M:%S} run_id={args.run_id} load_date={args.load_date} ИТОГО: {len(results) - failed} PASS, {failed} FAIL")
