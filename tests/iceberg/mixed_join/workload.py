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


def report_sql(name, orders, customers, stores, hint=None, order=None):
    include_store, condition = REPORTS[name]
    select = "SELECT" + (f" /*+ {hint} */" if hint else "")
    sql = f"{select} COUNT(*), SUM(o.id), SUM(OCTET_LENGTH(o.payload)) FROM {orders} AS o"
    # STRAIGHT_JOIN selects a concrete order without depending on whether a
    # LEADING hint can resolve an external catalog alias.
    if include_store and order is not None:
        joins = {
            "customers": f"{customers} AS c ON o.customer_id = c.id",
            "stores": f"{stores} AS s ON o.store_id = s.id",
        }
        for source in order:
            sql += " STRAIGHT_JOIN " + joins[source]
    else:
        sql += f" JOIN {customers} AS c ON o.customer_id = c.id"
        if include_store:
            sql += f" JOIN {stores} AS s ON o.store_id = s.id"
    if condition:
        sql += f" WHERE {condition}"
    return sql


def plan_hints(name):
    return {
        "build_customers": "HASH_JOIN_BUILD(app.c)",
        "merge": "MERGE_JOIN(app.c)",
    }
