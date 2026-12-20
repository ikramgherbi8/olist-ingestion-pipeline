import sys

import great_expectations as gx
import great_expectations.expectations as gxe

# Allowed values for order_status
STATUSES = [
    "created", "approved", "invoiced", "processing",
    "shipped", "delivered", "canceled", "unavailable",
]

# Checks specific to each table. Each entry is one Great Expectations rule.
# The key checks (not null, unique) are added separately in run_gate.
RULES = {
    "orders": [
        gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="order_purchase_timestamp"),
        gxe.ExpectColumnValuesToBeInSet(column="order_status", value_set=STATUSES),
    ],
    # A failed cast turns a value into null, so the null checks below also
    # catch prices or amounts that could not be converted to numbers.
    "order_items": [
        gxe.ExpectColumnValuesToNotBeNull(column="price"),
        gxe.ExpectColumnValuesToBeBetween(column="price", min_value=0),
        gxe.ExpectColumnValuesToNotBeNull(column="freight_value"),
        gxe.ExpectColumnValuesToBeBetween(column="freight_value", min_value=0),
    ],
    "order_payments": [
        gxe.ExpectColumnValuesToNotBeNull(column="payment_value"),
        gxe.ExpectColumnValuesToBeBetween(column="payment_value", min_value=0),
    ],
    "order_reviews": [
        gxe.ExpectColumnValuesToNotBeNull(column="review_score"),
        gxe.ExpectColumnValuesToBeBetween(column="review_score", min_value=1, max_value=5),
    ],
    # Reference tables
    "customers": [gxe.ExpectColumnValuesToNotBeNull(column="customer_unique_id")],
    "products": [],
    "sellers": [gxe.ExpectColumnValuesToNotBeNull(column="seller_zip_code_prefix")],
    "geolocation": [
        gxe.ExpectColumnValuesToBeBetween(column="geolocation_lat", min_value=-90, max_value=90),
        gxe.ExpectColumnValuesToBeBetween(column="geolocation_lng", min_value=-180, max_value=180),
    ],
    "category_translation": [
        gxe.ExpectColumnValuesToNotBeNull(column="product_category_name_english"),
    ],
    "fct_orders": [
        gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
        gxe.ExpectColumnValuesToBeBetween(column="items_revenue", min_value=0),
    ],
    "daily_sales_by_state": [
        gxe.ExpectColumnValuesToBeBetween(column="orders", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="revenue", min_value=0),
    ],
    "daily_sales_by_category": [
        gxe.ExpectColumnValuesToBeBetween(column="orders", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="revenue", min_value=0),
    ],
}


def run_gate(df, table, keys):
    """Run all checks on a Spark DataFrame. Stop the job if any check fails.

    Called before anything is written, so bad data never reaches silver.
    """
    # In-memory Great Expectations context: nothing is saved to disk
    context = gx.get_context(mode="ephemeral")
    # Wrap the whole DataFrame as one batch that the checks run against
    batch = (context.data_sources.add_spark(name="spark")
             .add_dataframe_asset(name=table)
             .add_batch_definition_whole_dataframe("day")
             .get_batch(batch_parameters={"dataframe": df}))

    # Key checks: no key column is empty, and keys are unique.
    # A single-column key and a multi-column key need different uniqueness rules.
    expectations = [gxe.ExpectColumnValuesToNotBeNull(column=k) for k in keys]
    if len(keys) == 1:
        expectations.append(gxe.ExpectColumnValuesToBeUnique(column=keys[0]))
    else:
        expectations.append(gxe.ExpectCompoundColumnsToBeUnique(column_list=keys))
    expectations += RULES[table]

    # Run every check and collect the failures, so the error message
    # lists all of them instead of only the first
    failed = []
    for expectation in expectations:
        result = batch.validate(expectation)
        if not result.success:
            config = result.expectation_config
            column = config.kwargs.get("column") or config.kwargs.get("column_list")
            failed.append(f"{config.type} on {column}")

    if failed:
        # sys.exit with a message prints it and stops the job with an error
        sys.exit(f"GE gate FAILED for {table}: " + "; ".join(failed))
    print(f"GE gate passed for {table}: {len(expectations)} checks")