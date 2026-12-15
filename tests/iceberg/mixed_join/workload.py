"""SQL shared by the Spark reference and TiLake benchmark."""

DAYS = 16
CUSTOMERS = 100_000
STORES = 4
DAY = "o.order_date >= DATE '2026-01-04' AND o.order_date < DATE '2026-01-05'"
REPORTS = {
    "two_day": (False, DAY),
    "two_full": (False, None),
    "two_customers": (False, "c.segment = 0"),
    "three_day": (True, DAY),
    "three_full": (True, None),
    "three_customers": (True, "c.segment = 0"),
    "three_store": (True, "s.market = 0"),
}
MIXED_REPORT = "three_full"


def report_sql(name, orders, customers, stores, hint=None):
    include_store, condition = REPORTS[name]
    select = "SELECT" + (f" /*+ {hint} */" if hint else "")
    sql = (
        f"{select} COUNT(*), SUM(o.id), SUM(OCTET_LENGTH(o.payload)) "
        f"FROM {orders} AS o JOIN {customers} AS c ON o.customer_id = c.id"
    )
    if include_store:
        sql += f" JOIN {stores} AS s ON o.store_id = s.id"
    if condition:
        sql += f" WHERE {condition}"
    return sql


def plan_hints(name):
    if REPORTS[name][0]:
        return {
            "customers_first": "LEADING(app.c, lake_bench.o, app.s)",
            "stores_first": "LEADING(app.s, lake_bench.o, app.c)",
        }
    return {
        "build_customers": "HASH_JOIN_BUILD(app.c)",
        "build_orders": "HASH_JOIN_BUILD(lake_bench.o)",
    }
