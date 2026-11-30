from shopstream.dq import Rule

TABLES = {
    "orders": {
        "columns": ["order_id", "customer_id", "status", "currency", "order_ts", "updated_at"],
        "cast": {"order_id": "bigint", "customer_id": "int", "order_ts": "timestamp", "updated_at": "timestamp"},
        "key": "order_id", "mode": "scd1",
        "rules": [Rule("order_id_not_null", "order_id IS NOT NULL"),
                  Rule("customer_id_valid", "customer_id IS NOT NULL OR _op = 'd'"),
                  Rule("valid_status", "_op = 'd' OR status IN ('PLACED','PAID','SHIPPED','DELIVERED','CANCELLED')"),
                  Rule("order_ts_parsed", "order_ts IS NOT NULL OR _op = 'd'")]},
    "order_items": {
        "columns": ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "updated_at"],
        "cast": {"order_item_id": "bigint", "order_id": "bigint", "product_id": "int",
                 "quantity": "int", "unit_price": "decimal(10,2)", "updated_at": "timestamp"},
        "key": "order_item_id", "mode": "scd1",
        "rules": [Rule("order_item_id_not_null", "order_item_id IS NOT NULL"),
                  Rule("quantity_positive", "_op = 'd' OR quantity > 0"),
                  Rule("unit_price_parsed", "_op = 'd' OR unit_price >= 0")]},
    "customers": {
        "columns": ["customer_id", "first_name", "last_name", "email", "phone",
                    "city", "country", "segment", "created_at", "updated_at"],
        "cast": {"customer_id": "int", "created_at": "timestamp", "updated_at": "timestamp"},
        "key": "customer_id", "mode": "scd2",
        "tracked": ["first_name", "last_name", "email", "phone", "city", "country", "segment"],
        "rules": [Rule("customer_id_not_null", "customer_id IS NOT NULL"),
                  Rule("email_format", "_op = 'd' OR email RLIKE '^[^@]+@[^@]+\\\\.[^@]+$'"),
                  Rule("valid_segment", "_op = 'd' OR segment IN ('BRONZE','SILVER','GOLD')")]},
    "products": {
        "columns": ["product_id", "sku", "name", "category", "price", "currency", "is_active", "updated_at"],
        "cast": {"product_id": "int", "price": "decimal(10,2)", "is_active": "boolean", "updated_at": "timestamp"},
        "key": "product_id", "mode": "scd2",
        "tracked": ["sku", "name", "category", "price", "currency", "is_active"],
        "rules": [Rule("product_id_not_null", "product_id IS NOT NULL"),
                  Rule("price_not_negative", "_op = 'd' OR price >= 0"),
                  Rule("currency_3_letters", "_op = 'd' OR length(currency) = 3")]},
}
