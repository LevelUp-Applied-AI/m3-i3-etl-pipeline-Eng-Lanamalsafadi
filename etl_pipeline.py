"""ETL Pipeline — Amman Digital Market Customer Analytics

Extracts data from PostgreSQL, transforms it into customer-level summaries,
validates data quality, and loads results to a database table and CSV file.
"""
from sqlalchemy import create_engine
import pandas as pd
import os


def extract(engine):
    """Extract all source tables from PostgreSQL into DataFrames.
       

    Args:
        engine: SQLAlchemy engine connected to the amman_market database

    Returns:
        dict: {"customers": df, "products": df, "orders": df, "order_items": df}
    """
    # TODO: Implement extraction

    print("Extracting Data")
    customers = pd.read_sql("SELECT * FROM customers", engine)
    products = pd.read_sql("SELECT * FROM products", engine)
    orders = pd.read_sql("SELECT * FROM orders", engine)
    order_items = pd.read_sql("SELECT * FROM order_items", engine)
      
    print(f"customers: {len(customers)}")
    print(f"products: {len(products)}")
    print(f"orders: {len(orders)}")
    print(f"order_items: {len(order_items)}")

    return {
        "customers": customers,
        "products": products,
        "orders": orders,
        "order_items": order_items}
    pass


def transform(data_dict):
    """Transform raw data into customer-level analytics summary.

    Steps:
    1. Join orders with order_items and products
    2. Compute line_total (quantity * unit_price)
    3. Filter out cancelled orders (status = 'cancelled')
    4. Filter out suspicious quantities (quantity > 100)
    5. Aggregate to customer level: total_orders, total_revenue,
       avg_order_value, top_category

    Args:
        data_dict: dict of DataFrames from extract()

    Returns:
        DataFrame: customer-level summary with columns:
            customer_id, customer_name, city, total_orders,
            total_revenue, avg_order_value, top_category
    """
    # TODO: Implement transformation
  
    print("Transforming Data")

    customers = data_dict["customers"]
    products = data_dict["products"]
    orders = data_dict["orders"]
    order_items = data_dict["order_items"]

    # filter
    orders = orders[orders["status"] != "cancelled"]
    order_items = order_items[order_items["quantity"] <= 100]

    # joins
    df = orders.merge(order_items, on="order_id") \
               .merge(products, on="product_id") \
               .merge(customers, on="customer_id")

    # line total
    df["line_total"] = df["quantity"] * df["unit_price"]

    # aggregations
    total_orders = df.groupby("customer_id")["order_id"].nunique()
    total_revenue = df.groupby("customer_id")["line_total"].sum()
    avg_order_value = total_revenue / total_orders

    # top category
    cat_rev = df.groupby(["customer_id", "category"])["line_total"].sum().reset_index()
    top_category = cat_rev.sort_values(
        ["customer_id", "line_total"], ascending=[True, False]
    ).drop_duplicates("customer_id")

    # final df
    result = customers[["customer_id", "name", "city"]].copy()

    result = result.merge(total_orders, on="customer_id")
    result = result.merge(total_revenue, on="customer_id")
    result = result.merge(avg_order_value, on="customer_id")
    result = result.merge(top_category[["customer_id", "category"]], on="customer_id")

    result.columns = [
        "customer_id",
        "customer_name",
        "city",
        "total_orders",
        "total_revenue",
        "avg_order_value",
        "top_category"
    ]

    print(f"Transformed rows: {len(result)}")

    return result
    pass


def validate(df):
    """Run data quality checks on the transformed DataFrame.

    Checks:
    - No nulls in customer_id or customer_name
    - total_revenue > 0 for all customers
    - No duplicate customer_ids
    - total_orders > 0 for all customers

    Args:
        df: transformed customer summary DataFrame

    Returns:
        dict: {check_name: bool} for each check

    Raises:
        ValueError: if any critical check fails
    """
    # TODO: Implement validation
    
    print("Validating Data")

    checks = {}

    checks["no_null_ids"] = df["customer_id"].notnull().all()
    checks["no_null_names"] = df["customer_name"].notnull().all()
    checks["revenue_positive"] = (df["total_revenue"] > 0).all()
    checks["no_duplicates"] = not df["customer_id"].duplicated().any()
    checks["orders_positive"] = (df["total_orders"] > 0).all()

    for k, v in checks.items():
        print(f"{k}: {'PASS' if v else 'FAIL'}")

    if not all(checks.values()):
        raise ValueError("❌ Validation failed")

    return checks

    pass


def load(df, engine, csv_path):
    """Load customer summary to PostgreSQL table and CSV file.

    Args:
        df: validated customer summary DataFrame
        engine: SQLAlchemy engine
        csv_path: path for CSV output
    """
    # TODO: Implement loading
    pass


def main():
    """Orchestrate the ETL pipeline: extract -> transform -> validate -> load."""
    # TODO: Implement main orchestration
    # 1. Create engine from DATABASE_URL env var (or default)
    # 2. Extract
    # 3. Transform
    # 4. Validate
    # 5. Load to customer_summary table and output/customer_analytics.csv
    pass


if __name__ == "__main__":
    main()
