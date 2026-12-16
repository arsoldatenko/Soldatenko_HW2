import json
import os
from pathlib import Path
from datetime import datetime, timedelta

import requests
import psycopg2
from psycopg2.extras import Json
from airflow.sdk import DAG, task, get_current_context


@task(retries=2, retry_delay=timedelta(seconds=5))
def get_products():
    batch = get_current_context()["params"]["batch"]
    if batch in ("batch1", "batch2"):
        path = Path(__file__).parent.parent / "sample_data" / (batch + ".json")
        with open(path, encoding="utf-8") as file:
            return json.load(file)
    if batch != "api":
        raise ValueError("нет такого пакета")

    products = []
    skip=0

    while True:
        response = requests.get(os.environ["API_URL"], params={
            "limit": 50,
            "skip": skip,
            "select": "id,title,category,price,stock"
        }, timeout=30)
        response.raise_for_status()
        page = response.json()
        if not page["products"]:
            raise ValueError("API вернул пустую страницу")

        products.extend(page["products"])
        skip += len(page["products"])
        if skip >= page["total"]:
            break

    return products


def connect_db():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"]
    )


@task
def load_stg(products):
    conn = connect_db()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE stg.products")
            for i, product in enumerate(products,1):
                if product.get("id") in (None, ""):
                    raise ValueError(f"строка {i}, нет id")
                if product.get("price") is None or product["price"] < 0:
                    raise ValueError(f"строка {i}, нет цены или цена отрицательная")
                cur.execute("INSERT INTO stg.products (row_num, data) VALUES (%s, %s)",
                            (i, Json(product)))
            print("Проверены id и цены, товаров",len(products))
    finally:
        conn.close()


@task
def load_ods():
    conn = connect_db()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("""
                CREATE TEMP TABLE new_products AS
                WITH products AS (
                    SELECT row_num,
                           (data->>'id')::int AS id,
                           trim(data->>'title') AS product_name,
                           trim(data->>'category') AS category,
                           (data->>'price')::numeric AS price,
                           (data->>'stock')::int AS stock
                    FROM stg.products
                )
                SELECT DISTINCT ON (id) id, product_name, category, round(price, 2) AS price, stock
                FROM products
                WHERE id IS NOT NULL AND product_name <> '' AND category <> ''
                  AND price >= 0 AND stock >= 0
                ORDER BY id, row_num
            """)
            if cur.rowcount == 0:
                raise ValueError("после обработки не осталось товаров")

            cur.execute("""
                UPDATE ods.products p
                SET product_name = n.product_name, category = n.category,
                    price = n.price, stock = n.stock
                FROM new_products n
                WHERE p.id = n.id AND (p.product_name <> n.product_name
                    OR p.category <> n.category OR p.price <> n.price OR p.stock <> n.stock)
            """)
            print("Обновлено",cur.rowcount)

            cur.execute("""
                INSERT INTO ods.products (id, product_name, category, price, stock)
                SELECT id, product_name, category, price, stock FROM new_products
                WHERE id NOT IN (SELECT id FROM ods.products)
            """)
            print("Добавлено", cur.rowcount)

            cur.execute("""
                DELETE FROM ods.products p
                WHERE NOT EXISTS (
                    SELECT 1 FROM stg.products s WHERE (s.data->>'id')::int = p.id
                )
            """)
            print("Удалено", cur.rowcount)
    finally:
        conn.close()


with DAG("products_etl", start_date=datetime(2026,1,1),
         schedule=None, catchup=False, max_active_runs=1,
         params={"batch": "api"}):
    products = get_products()
    load_stg(products) >> load_ods()
