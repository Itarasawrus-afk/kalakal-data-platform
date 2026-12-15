
import json
from decimal import Decimal


class WarehouseQualityError(RuntimeError):

    def __init__(self, results):
        self.results = results

        failures = [
            r["check_name"]
            for r in results
            if r["check_status"] == "FAIL"
            and r["is_blocking"]
        ]

        super().__init__(
            "Blocking quality checks failed: "
            + ", ".join(failures)
        )


def run_quality_checks(cur):
    results = []

    def scalar(sql):
        cur.execute(sql)
        return cur.fetchone()[0]

    def compare(
        name,
        expected,
        actual,
        tolerance=0,
        blocking=True,
        details=None,
    ):
        expected = Decimal(str(expected))
        actual = Decimal(str(actual))
        difference = actual - expected

        passed = abs(difference) <= Decimal(
            str(tolerance)
        )

        status = (
            "PASS" if passed
            else "FAIL" if blocking
            else "WARN"
        )

        result = {
            "check_name": name,
            "expected_value": str(expected),
            "actual_value": str(actual),
            "difference": str(difference),
            "check_status": status,
            "is_blocking": blocking,
            "details": details,
        }

        results.append(result)

        print(
            f"[{status}] {name} | "
            f"Expected: {expected} | "
            f"Actual: {actual} | "
            f"Difference: {difference}",
            flush=True,
        )

    def zero(name, sql, details=None):
        compare(
            name,
            0,
            scalar(sql),
            details=details,
        )

    # ==============================================
    # 1. INGESTION RECONCILIATION
    # ==============================================

    zero(
        "manifest_row_reconciliation",
        """
        SELECT COUNT(*)
        FROM raw.file_manifest
        WHERE rows_in <>
            rows_loaded + rows_quarantined
        """,
    )

    # ==============================================
    # 2. FACT GRAIN UNIQUENESS
    # ==============================================

    fact_grains = {
        "fact_pos_sales":
            "receipt_no, line_no, txn_type",

        "fact_online_sales":
            "order_id, line_no",

        "fact_order_fulfillment":
            "order_id",

        "fact_inventory_snapshot":
            "date_key, store_key, product_key",
    }

    for table, grain in fact_grains.items():
        zero(
            f"{table}_duplicate_grain",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT {grain}
                FROM warehouse.{table}
                GROUP BY {grain}
                HAVING COUNT(*) > 1
            ) duplicates
            """,
        )

        row_count = scalar(
            f"SELECT COUNT(*) FROM warehouse.{table}"
        )

        compare(
            f"{table}_nonempty",
            1,
            int(row_count > 0),
            details=f"Fact rows: {row_count}",
        )

    # ==============================================
    # 3. POS ROW AND MONETARY RECONCILIATION
    # ==============================================

    compare(
        "pos_row_reconciliation",
        scalar(
            "SELECT COUNT(*) FROM staging.pos_sales"
        ),
        scalar(
            "SELECT COUNT(*) "
            "FROM warehouse.fact_pos_sales"
        ),
    )

    compare(
        "pos_signed_sales_reconciliation",
        scalar(
            """
            SELECT COALESCE(SUM(
                CASE
                    WHEN UPPER(txn_type)
                        IN ('VOID', 'RETURN')
                        AND net_amount > 0
                    THEN -net_amount
                    ELSE net_amount
                END
            ), 0)
            FROM staging.pos_sales
            """
        ),
        scalar(
            """
            SELECT COALESCE(SUM(net_amount), 0)
            FROM warehouse.fact_pos_sales
            """
        ),
        tolerance="0.01",
    )

    # ==============================================
    # 4. ONLINE LATEST-VERSION RECONCILIATION
    # ==============================================

    cur.execute(
        """
        WITH latest_orders AS (
            SELECT DISTINCT ON (order_id)
                order_id,
                order_version
            FROM staging.online_orders
            ORDER BY
                order_id,
                order_version DESC,
                updated_at DESC
        )
        SELECT
            COUNT(*),
            COALESCE(SUM(
                (
                    i.qty * i.unit_price
                    - i.discount
                )::NUMERIC(12,2)
            ), 0)
        FROM latest_orders o
        JOIN staging.online_order_items i
          ON o.order_id = i.order_id
         AND o.order_version = i.order_version
        """
    )

    expected_online_rows, expected_online_sales = (
        cur.fetchone()
    )

    compare(
        "online_latest_version_row_reconciliation",
        expected_online_rows,
        scalar(
            "SELECT COUNT(*) "
            "FROM warehouse.fact_online_sales"
        ),
    )

    compare(
        "online_net_sales_reconciliation",
        expected_online_sales,
        scalar(
            """
            SELECT COALESCE(SUM(net_item_amount), 0)
            FROM warehouse.fact_online_sales
            """
        ),
        tolerance="0.01",
    )

    compare(
        "fulfillment_order_reconciliation",
        scalar(
            """
            SELECT COUNT(DISTINCT order_id)
            FROM staging.online_orders
            """
        ),
        scalar(
            """
            SELECT COUNT(*)
            FROM warehouse.fact_order_fulfillment
            """
        ),
    )

    # ==============================================
    # 5. INVENTORY QUANTITY RECONCILIATION
    # ==============================================

    for column in [
        "on_hand_qty",
        "on_order_qty",
    ]:
        compare(
            f"inventory_{column}_reconciliation",
            scalar(
                f"""
                SELECT COALESCE(SUM({column}), 0)
                FROM staging.inventory
                """
            ),
            scalar(
                f"""
                SELECT COALESCE(SUM({column}), 0)
                FROM warehouse.fact_inventory_snapshot
                """
            ),
        )

    # Reconcile inventory at its mapped warehouse grain.

    compare(
        "inventory_mapped_grain_reconciliation",
        scalar(
            """
            SELECT COUNT(*)
            FROM (
                SELECT
                    inv.snapshot_date,
                    COALESCE(st.store_key, -1),
                    COALESCE(pr.product_key, -1)
                FROM staging.inventory inv
                LEFT JOIN warehouse.dim_store st
                  ON inv.store_code = st.store_code
                 AND inv.snapshot_date BETWEEN
                     st.effective_from
                     AND st.effective_to
                LEFT JOIN warehouse.dim_product pr
                  ON inv.sku = pr.sku
                 AND inv.snapshot_date BETWEEN
                     pr.effective_from
                     AND pr.effective_to
                GROUP BY 1, 2, 3
            ) mapped_inventory
            """
        ),
        scalar(
            """
            SELECT COUNT(*)
            FROM warehouse.fact_inventory_snapshot
            """
        ),
    )

    # ==============================================
    # 6. FOREIGN KEY COMPLETENESS
    # ==============================================

    fact_keys = {
        "fact_pos_sales": [
            "date_key",
            "store_key",
            "product_key",
            "customer_key",
            "payment_method_key",
            "promo_key",
        ],

        "fact_online_sales": [
            "date_key",
            "store_key",
            "product_key",
            "customer_key",
            "payment_method_key",
            "promo_key",
        ],

        "fact_order_fulfillment": [
            "order_date_key",
            "promised_date_key",
            "delivered_date_key",
            "completed_date_key",
            "store_key",
            "customer_key",
            "payment_method_key",
            "rider_key",
        ],

        "fact_inventory_snapshot": [
            "date_key",
            "store_key",
            "product_key",
        ],
    }

    for table, keys in fact_keys.items():
        condition = " OR ".join(
            f"{key} IS NULL"
            for key in keys
        )

        zero(
            f"{table}_null_foreign_keys",
            f"""
            SELECT COUNT(*)
            FROM warehouse.{table}
            WHERE {condition}
            """,
        )

    # ==============================================
    # 7. SCD TYPE 2 CONSISTENCY
    # ==============================================

    scd_dimensions = [
        ("dim_store", "store_code", "store_key"),
        ("dim_product", "sku", "product_key"),
        ("dim_customer", "customer_id", "customer_key"),
    ]

    for table, business_key, surrogate_key in (
        scd_dimensions
    ):
        zero(
            f"{table}_invalid_current_versions",
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT {business_key}
                FROM warehouse.{table}
                WHERE {surrogate_key} <> -1
                GROUP BY {business_key}
                HAVING COUNT(*) FILTER (
                    WHERE is_current
                ) <> 1
            ) invalid_keys
            """,
        )

        zero(
            f"{table}_invalid_intervals",
            f"""
            SELECT COUNT(*)
            FROM warehouse.{table}
            WHERE effective_from > effective_to
            """,
        )

        zero(
            f"{table}_overlapping_intervals",
            f"""
            WITH versions AS (
                SELECT
                    {business_key},
                    effective_from,
                    MAX(effective_to) OVER (
                        PARTITION BY {business_key}
                        ORDER BY effective_from
                        ROWS BETWEEN
                            UNBOUNDED PRECEDING
                            AND 1 PRECEDING
                    ) AS previous_end
                FROM warehouse.{table}
                WHERE {surrogate_key} <> -1
            )
            SELECT COUNT(*)
            FROM versions
            WHERE previous_end >= effective_from
            """,
        )

        zero(
            f"{table}_invalid_current_end_date",
            f"""
            SELECT COUNT(*)
            FROM warehouse.{table}
            WHERE is_current <>
                (effective_to = DATE '9999-12-31')
            """,
        )

    # ==============================================
    # 8. UNKNOWN DIMENSION MEMBERS
    # ==============================================

    sentinel_dimensions = {
        "dim_date": "date_key",
        "dim_store": "store_key",
        "dim_product": "product_key",
        "dim_customer": "customer_key",
        "dim_payment_method": "payment_method_key",
        "dim_rider": "rider_key",
        "dim_promotion": "promo_key",
    }

    for table, key in sentinel_dimensions.items():
        compare(
            f"{table}_unknown_member",
            1,
            scalar(
                f"""
                SELECT COUNT(*)
                FROM warehouse.{table}
                WHERE {key} = -1
                """
            ),
        )

    # ==============================================
    # 9. FINAL QUALITY GATE
    # ==============================================

    failures = [
        r for r in results
        if r["check_status"] == "FAIL"
        and r["is_blocking"]
    ]

    passed = sum(
        r["check_status"] == "PASS"
        for r in results
    )

    print("\nQUALITY CHECK SUMMARY", flush=True)
    print(f"Total checks: {len(results)}", flush=True)
    print(f"Passed: {passed}", flush=True)
    print(f"Blocking failures: {len(failures)}", flush=True)

    if failures:
        raise WarehouseQualityError(results)

    return results
