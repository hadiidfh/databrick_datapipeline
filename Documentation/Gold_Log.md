# Gold Layer Build Log

| Field | Value |
|---|---|
| Pipeline run ID | `01594855-5c33-4585-90ab-9c137024df99` |
| Started | 2026-12-02 00:58:03,430 |
| Finished | 2026-12-02 00:59:57,738 |
| Duration | ~1 min 54 s |
| Source | 8 `silver_validated_*` tables |
| Output | 15 tables (5 dimensions, 1 bridge, 4 facts, 5 marts) |
| Overall status | ✅ All checks passed |

## Silver Inputs

| Table | Rows |
|---|---:|
| silver_validated_district | 77 |
| silver_validated_account | 4,500 |
| silver_validated_client | 5,369 |
| silver_validated_disp | 5,369 |
| silver_validated_card | 892 |
| silver_validated_loan | 682 |
| silver_validated_order | 6,471 |
| silver_validated_trans | 1,056,319 |

## Gold Outputs

| Table | Type | Rows |
|---|---|---:|
| dim_date | Dimension | 2,191 |
| dim_district | Dimension | 77 |
| dim_account | Dimension | 4,500 |
| dim_client | Dimension | 5,369 |
| dim_transaction_type | Dimension | 14 |
| bridge_account_client | Bridge | 5,369 |
| fact_transaction | Fact | 1,056,319 |
| fact_loan | Fact | 682 |
| fact_standing_order | Fact | 6,471 |
| fact_account_monthly | Fact | 185,615 |
| mart_customer_360 | Mart | 4,500 |
| mart_segment_summary | Mart | 56 |
| mart_district_service | Mart | 77 |
| mart_product_opportunity | Mart | 796 |
| mart_monthly_activity | Mart | 576 |

## Validation Checks

| # | Check | Result |
|---|---|---|
| 1 | Silver trans vs fact_transaction | rows 1,056,319 = 1,056,319; amount 6,257,793,560.30 = 6,257,793,560.30 ✅ |
| 2 | fact_transaction vs fact_account_monthly | credit 3,227,472,424.50 = 3,227,472,424.50; debit 3,030,321,135.80 = 3,030,321,135.80 ✅ |
| 3 | Accounts vs mart_customer_360 | 4,500 = 4,500; 0 accounts without segment ✅ |
| 4 | Key uniqueness | Checked on 15 tables ✅ |
| 5 | Key relationships | 22 relationships checked ✅ |
| 6 | Date ceiling | No Gold date after 1998-12-31 ✅ |

## Customer Segments

Segment thresholds: **high_value** = avg_balance ≥ 46,709.76; **low_engagement** = customer transactions in last 12 months < 36.

| Segment | Accounts |
|---|---:|
| at_risk | 297 |
| card_active | 86 |
| cash_reliant | 1,415 |
| high_value | 845 |
| low_engagement | 132 |
| pensioner | 737 |
| standard | 988 |
| **Total** | **4,500** |

## Product Opportunities

| Opportunity | Accounts |
|---|---:|
| offer_debit_card | 5 |
| offer_overdraft_review | 119 |
| offer_savings_product | 627 |
| proactive_collections_contact | 45 |
| **Total** | **796** |

## Warnings

- PySpark `UserWarning` (after caching `trans_by_account`): a window operation has no partition defined, so Spark moves all data to a single partition. The run still completed, but this can slow down larger datasets.

## Full Log

```text
2026-12-02 00:58:03,430 | INFO | berka.gold | Gold run started, pipeline_run_id=01594855-5c33-4585-90ab-9c137024df99
2026-12-02 00:58:04,536 | INFO | berka.gold | Read silver_validated_district              77 rows
2026-12-02 00:58:04,837 | INFO | berka.gold | Read silver_validated_account             4500 rows
2026-12-02 00:58:05,107 | INFO | berka.gold | Read silver_validated_client              5369 rows
2026-12-02 00:58:05,826 | INFO | berka.gold | Read silver_validated_disp                5369 rows
2026-12-02 00:58:06,102 | INFO | berka.gold | Read silver_validated_card                 892 rows
2026-12-02 00:58:06,379 | INFO | berka.gold | Read silver_validated_loan                 682 rows
2026-12-02 00:58:06,679 | INFO | berka.gold | Read silver_validated_order               6471 rows
2026-12-02 00:58:06,963 | INFO | berka.gold | Read silver_validated_trans            1056319 rows
2026-12-02 00:58:10,345 | INFO | berka.gold | Wrote dim_date                           2191 rows
2026-12-02 00:58:13,678 | INFO | berka.gold | Wrote dim_district                         77 rows
2026-12-02 00:58:18,751 | INFO | berka.gold | Wrote dim_account                        4500 rows
2026-12-02 00:58:22,572 | INFO | berka.gold | Wrote dim_client                         5369 rows
2026-12-02 00:58:26,415 | INFO | berka.gold | Wrote dim_transaction_type                 14 rows
2026-12-02 00:58:29,949 | INFO | berka.gold | Wrote bridge_account_client              5369 rows
2026-12-02 00:58:37,779 | INFO | berka.gold | Wrote fact_transaction                1056319 rows
2026-12-02 00:58:41,075 | INFO | berka.gold | Wrote fact_loan                           682 rows
2026-12-02 00:58:44,275 | INFO | berka.gold | Wrote fact_standing_order                6471 rows
2026-12-02 00:58:49,149 | INFO | berka.gold | Cached fact_account_monthly (185615 rows)
2026-12-02 00:58:53,118 | INFO | berka.gold | Wrote fact_account_monthly             185615 rows
2026-12-02 00:58:56,043 | INFO | berka.gold | Cached trans_by_account (4500 rows)


/databricks/python/lib/python3.12/site-packages/pyspark/sql/connect/expressions.py:1155: UserWarning: WARN WindowExpression: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.
  warnings.warn(


2026-12-02 00:58:59,961 | INFO | berka.gold | Segment thresholds: high_value avg_balance >= 46709.76, low_engagement customer trans 12m < 36.0
2026-12-02 00:59:05,919 | INFO | berka.gold | Cached customer_features (4500 rows)
2026-12-02 00:59:09,620 | INFO | berka.gold | Wrote mart_customer_360                  4500 rows
2026-12-02 00:59:13,914 | INFO | berka.gold | Wrote mart_segment_summary                 56 rows
2026-12-02 00:59:18,130 | INFO | berka.gold | Wrote mart_district_service                77 rows
2026-12-02 00:59:22,522 | INFO | berka.gold | Wrote mart_product_opportunity            796 rows
2026-12-02 00:59:27,303 | INFO | berka.gold | Wrote mart_monthly_activity               576 rows
2026-12-02 00:59:28,462 | INFO | berka.gold | Check 1: silver trans rows=1056319 amount=6257793560.30 | fact_transaction rows=1056319 amount=6257793560.30
2026-12-02 00:59:30,443 | INFO | berka.gold | Check 2: credit fact=3227472424.50 monthly=3227472424.50 | debit fact=3030321135.80 monthly=3030321135.80
2026-12-02 00:59:31,694 | INFO | berka.gold | Check 3: accounts=4500, mart_customer_360 rows=4500, without segment=0
2026-12-02 00:59:39,888 | INFO | berka.gold | Check 4: key uniqueness checked on 15 tables
2026-12-02 00:59:52,439 | INFO | berka.gold | Check 5: 22 key relationships checked
2026-12-02 00:59:56,135 | INFO | berka.gold | Check 6: no Gold date after 1998-12-31
2026-12-02 00:59:56,931 | INFO | berka.gold | Segment at_risk             297 accounts
2026-12-02 00:59:56,932 | INFO | berka.gold | Segment card_active          86 accounts
2026-12-02 00:59:56,932 | INFO | berka.gold | Segment cash_reliant       1415 accounts
2026-12-02 00:59:56,932 | INFO | berka.gold | Segment high_value          845 accounts
2026-12-02 00:59:56,933 | INFO | berka.gold | Segment low_engagement      132 accounts
2026-12-02 00:59:56,934 | INFO | berka.gold | Segment pensioner           737 accounts
2026-12-02 00:59:56,934 | INFO | berka.gold | Segment standard            988 accounts
2026-12-02 00:59:57,380 | INFO | berka.gold | Opportunity offer_debit_card                    5 accounts
2026-12-02 00:59:57,381 | INFO | berka.gold | Opportunity offer_overdraft_review            119 accounts
2026-12-02 00:59:57,381 | INFO | berka.gold | Opportunity offer_savings_product             627 accounts
2026-12-02 00:59:57,381 | INFO | berka.gold | Opportunity proactive_collections_contact      45 accounts
2026-12-02 00:59:57,482 | INFO | berka.gold | Unpersisted fact_account_monthly
2026-12-02 00:59:57,589 | INFO | berka.gold | Unpersisted trans_by_account
2026-12-02 00:59:57,737 | INFO | berka.gold | Unpersisted customer_features
2026-12-02 00:59:57,738 | INFO | berka.gold | Gold run finished, pipeline_run_id=01594855-5c33-4585-90ab-9c137024df99 - all checks passed
```
