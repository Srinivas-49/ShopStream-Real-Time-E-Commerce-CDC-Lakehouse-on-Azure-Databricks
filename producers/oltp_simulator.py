import logging
import os
import random
import sys
import time

import psycopg

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("oltp")
NEXT_STATUS = {"PLACED": "PAID", "PAID": "SHIPPED", "SHIPPED": "DELIVERED"}
CITIES = ["Seattle", "Austin", "London", "Berlin", "Bengaluru", "Hyderabad", "Toronto", "Sydney"]


def tick(conn):
    with conn.transaction():
        for _ in range(random.randint(1, 5)):
            cust = random.randint(1, 2000)
            cur = random.choice(["USD", "USD", "EUR", "GBP", "INR"])
            order_id = conn.execute(
                "INSERT INTO orders (customer_id, status, currency) VALUES (%s,'PLACED',%s) RETURNING order_id",
                (cust, cur)).fetchone()[0]
            for _ in range(random.randint(1, 4)):
                pid = random.randint(1, 500)
                conn.execute(
                    "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                    "SELECT %s, product_id, %s, price FROM products WHERE product_id=%s",
                    (order_id, random.randint(1, 3), pid))
        rows = conn.execute(
            "SELECT order_id, status FROM orders WHERE status IN ('PLACED','PAID','SHIPPED') "
            "ORDER BY random() LIMIT 5").fetchall()
        for oid, st in rows:
            new = "CANCELLED" if (st == "PLACED" and random.random() < 0.1) else NEXT_STATUS[st]
            conn.execute("UPDATE orders SET status=%s WHERE order_id=%s", (new, oid))
        if random.random() < 0.3:
            conn.execute("UPDATE customers SET city=%s, segment=%s WHERE customer_id=%s",
                         (random.choice(CITIES), random.choice(["BRONZE", "SILVER", "GOLD"]),
                          random.randint(1, 2000)))
        if random.random() < 0.2:
            conn.execute("UPDATE products SET price = round(price * %s::numeric, 2) WHERE product_id=%s",
                         (random.choice([0.9, 1.05, 1.1]), random.randint(1, 500)))
        if random.random() < 0.05:
            conn.execute("DELETE FROM orders WHERE order_id = (SELECT order_id FROM orders "
                         "WHERE status='CANCELLED' ORDER BY order_id LIMIT 1)")
        if random.random() < 0.5:
            conn.execute("INSERT INTO reviews (product_id, customer_id, rating, review_text) "
                         "VALUES (%s,%s,%s,'simulated review')",
                         (random.randint(1, 500), random.randint(1, 2000), random.randint(1, 5)))


def main():
    url = os.environ["DATABASE_URL"]
    while True:
        try:
            with psycopg.connect(url, autocommit=True) as conn:
                log.info("connected to postgres")
                while True:
                    tick(conn)
                    time.sleep(2)
        except Exception as exc:
            log.error("simulator error, reconnecting in 5s: %s", exc)
            time.sleep(5)


if __name__ == "__main__":
    main()
