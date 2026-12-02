# Silver Layer Transformation Log

| Field | Value |
|---|---|
| Pipeline run ID | `cde8e819-c10a-404a-878c-1f105cd4e7e7` |
| Started | 2026-12-02 00:55:09,654 |
| Finished | 2026-12-02 00:57:56,608 |
| Duration | ~2 min 47 s |
| Spark setting | `spark.sql.legacy.timeParserPolicy = CORRECTED` |
| Source | `berka_data_pipeline`.`bronze_layer` (8 tables) |
| DQ run log | 100 rows appended |
| Overall status | ✅ All 8 entities OK. 1 row quarantined (trans) |

## Silver Reconciliation

| Entity | Bronze | Silver | Quarantine | Q % | Status |
|---|---:|---:|---:|---:|---|
| district | 77 | 77 | 0 | 0.000% | OK |
| account | 4,500 | 4,500 | 0 | 0.000% | OK |
| client | 5,369 | 5,369 | 0 | 0.000% | OK |
| disp | 5,369 | 5,369 | 0 | 0.000% | OK |
| card | 892 | 892 | 0 | 0.000% | OK |
| loan | 682 | 682 | 0 | 0.000% | OK |
| order | 6,471 | 6,471 | 0 | 0.000% | OK |
| trans | 1,056,320 | 1,056,319 | 1 | 0.000% | OK |

## Data Quality Findings

All other structure and validation checks passed with 0 failures. Only these two failed:

| Entity | Stage | Check | Severity | Failed | Effect |
|---|---|---|---|---:|---|
| trans | structure | `STRUCT_CONTENT_DUPLICATE` | CRITICAL | 1 of 1,056,320 | Row quarantined |
| trans | validation | `WARN_TYPE_RECODED` | WARNING | 16,666 of 1,056,319 | Kept in silver (warning only) |

## Checks Run per Entity

| Entity | Structure checks | Validation checks |
|---|---|---|
| district | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, NOT_DECIMAL, NOT_DECIMAL_OR_MISSING_TOKEN | PK_DUPLICATE |
| account | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, BAD_DATE, DOMAIN | DATE_NULL, DATE_RANGE, UNMAPPED_CODE, PK_DUPLICATE, FK_ORPHAN |
| client | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, BAD_BIRTH_NUMBER | DATE_NULL, BIRTH_DATE_RANGE, PK_DUPLICATE, FK_ORPHAN |
| disp | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, DOMAIN | UNMAPPED_CODE, PK_DUPLICATE, FK_ORPHAN, ACCOUNT_OWNER |
| card | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, BAD_DATE, DOMAIN | DATE_NULL, DATE_RANGE, PK_DUPLICATE, FK_ORPHAN, WARN_EVENT_BEFORE_ACCOUNT_OPEN, WARN_CARD_HOLDER_NOT_OWNER |
| loan | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, NOT_DECIMAL, BAD_DATE, DOMAIN | DATE_NULL, DATE_RANGE, UNMAPPED_CODE, NEGATIVE_AMOUNT, PK_DUPLICATE, FK_ORPHAN, WARN_EVENT_BEFORE_ACCOUNT_OPEN, WARN_LOAN_PAYMENT_MISMATCH |
| order | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, CONTENT_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, NOT_DECIMAL, DOMAIN, BAD_BANK_CODE | UNMAPPED_CODE, NEGATIVE_AMOUNT, PK_DUPLICATE, FK_ORPHAN |
| trans | CORRUPT_RECORD, PK_NULL, PK_DUPLICATE, CONTENT_DUPLICATE, REQUIRED_NULL, NOT_INTEGER, NOT_DECIMAL, BAD_DATE, DOMAIN, BAD_BANK_CODE | DATE_NULL, DATE_RANGE, UNMAPPED_CODE, NEGATIVE_AMOUNT, PK_DUPLICATE, FK_ORPHAN, WARN_EVENT_BEFORE_ACCOUNT_OPEN, WARN_TYPE_RECODED |

Structure checks are prefixed `STRUCT_`. Validation checks are prefixed `VALID_` unless they already start with `WARN_`.

## Full Log

```text
2026-12-02 00:55:08,988 | INFO | berka.silver | Spark setting spark.sql.legacy.timeParserPolicy = CORRECTED
2026-12-02 00:55:09,654 | INFO | berka.silver | Silver run started, pipeline_run_id=cde8e819-c10a-404a-878c-1f105cd4e7e7
2026-12-02 00:55:15,315 | INFO | berka.silver | Cached district:bronze (77 rows)
2026-12-02 00:55:15,316 | INFO | berka.silver | [district] extracted 77 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_district`
2026-12-02 00:55:17,791 | INFO | berka.silver | Cached account:bronze (4500 rows)
2026-12-02 00:55:17,791 | INFO | berka.silver | [account] extracted 4500 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_account`
2026-12-02 00:55:20,350 | INFO | berka.silver | Cached client:bronze (5369 rows)
2026-12-02 00:55:20,351 | INFO | berka.silver | [client] extracted 5369 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_client`
2026-12-02 00:55:22,804 | INFO | berka.silver | Cached disp:bronze (5369 rows)
2026-12-02 00:55:22,805 | INFO | berka.silver | [disp] extracted 5369 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_disp`
2026-12-02 00:55:25,251 | INFO | berka.silver | Cached card:bronze (892 rows)
2026-12-02 00:55:25,252 | INFO | berka.silver | [card] extracted 892 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_card`
2026-12-02 00:55:27,600 | INFO | berka.silver | Cached loan:bronze (682 rows)
2026-12-02 00:55:27,600 | INFO | berka.silver | [loan] extracted 682 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_loan`
2026-12-02 00:55:30,179 | INFO | berka.silver | Cached order:bronze (6471 rows)
2026-12-02 00:55:30,179 | INFO | berka.silver | [order] extracted 6471 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_order`
2026-12-02 00:55:34,742 | INFO | berka.silver | Cached trans:bronze (1056320 rows)
2026-12-02 00:55:34,743 | INFO | berka.silver | [trans] extracted 1056320 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_trans`
2026-12-02 00:55:37,731 | INFO | berka.silver | Cached district:checkpoint1 (77 rows)
2026-12-02 00:55:38,383 | INFO | berka.silver | [district] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 77
2026-12-02 00:55:38,384 | INFO | berka.silver | [district] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 77
2026-12-02 00:55:38,385 | INFO | berka.silver | [district] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 77
2026-12-02 00:55:38,385 | INFO | berka.silver | [district] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 77
2026-12-02 00:55:38,386 | INFO | berka.silver | [district] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 77
2026-12-02 00:55:38,386 | INFO | berka.silver | [district] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 77
2026-12-02 00:55:38,387 | INFO | berka.silver | [district] structure  STRUCT_NOT_DECIMAL_OR_MISSING_TOKEN  CRITICAL failed 0 of 77
2026-12-02 00:55:42,227 | INFO | berka.silver | Cached district:checkpoint2 (77 rows)
2026-12-02 00:55:42,951 | INFO | berka.silver | [district] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 77
2026-12-02 00:55:50,639 | INFO | berka.silver | [district] saved: silver=77, quarantine=0 (bronze=77)
2026-12-02 00:55:52,712 | INFO | berka.silver | Cached district:validated (77 rows)
2026-12-02 00:55:52,836 | INFO | berka.silver | Unpersisted district:checkpoint2
2026-12-02 00:55:52,945 | INFO | berka.silver | Unpersisted district:checkpoint1
2026-12-02 00:55:53,052 | INFO | berka.silver | Unpersisted district:bronze
2026-12-02 00:55:55,747 | INFO | berka.silver | Cached account:checkpoint1 (4500 rows)
2026-12-02 00:55:56,405 | INFO | berka.silver | [account] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 4500
2026-12-02 00:55:56,405 | INFO | berka.silver | [account] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 4500
2026-12-02 00:55:56,406 | INFO | berka.silver | [account] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 4500
2026-12-02 00:55:56,407 | INFO | berka.silver | [account] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 4500
2026-12-02 00:55:56,407 | INFO | berka.silver | [account] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 4500
2026-12-02 00:55:56,408 | INFO | berka.silver | [account] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 4500
2026-12-02 00:55:56,408 | INFO | berka.silver | [account] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 4500
2026-12-02 00:55:59,626 | INFO | berka.silver | Cached account:checkpoint2 (4500 rows)
2026-12-02 00:56:00,280 | INFO | berka.silver | [account] validation VALID_DATE_NULL                      CRITICAL failed 0 of 4500
2026-12-02 00:56:00,280 | INFO | berka.silver | [account] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 4500
2026-12-02 00:56:00,281 | INFO | berka.silver | [account] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 4500
2026-12-02 00:56:00,282 | INFO | berka.silver | [account] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 4500
2026-12-02 00:56:00,282 | INFO | berka.silver | [account] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 4500
2026-12-02 00:56:07,130 | INFO | berka.silver | [account] saved: silver=4500, quarantine=0 (bronze=4500)
2026-12-02 00:56:09,234 | INFO | berka.silver | Cached account:validated (4500 rows)
2026-12-02 00:56:09,362 | INFO | berka.silver | Unpersisted account:checkpoint2
2026-12-02 00:56:09,472 | INFO | berka.silver | Unpersisted account:checkpoint1
2026-12-02 00:56:09,571 | INFO | berka.silver | Unpersisted account:bronze
2026-12-02 00:56:11,984 | INFO | berka.silver | Cached client:checkpoint1 (5369 rows)
2026-12-02 00:56:12,989 | INFO | berka.silver | [client] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 5369
2026-12-02 00:56:12,989 | INFO | berka.silver | [client] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 5369
2026-12-02 00:56:12,990 | INFO | berka.silver | [client] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 5369
2026-12-02 00:56:12,990 | INFO | berka.silver | [client] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 5369
2026-12-02 00:56:12,991 | INFO | berka.silver | [client] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 5369
2026-12-02 00:56:12,991 | INFO | berka.silver | [client] structure  STRUCT_BAD_BIRTH_NUMBER              CRITICAL failed 0 of 5369
2026-12-02 00:56:16,477 | INFO | berka.silver | Cached client:checkpoint2 (5369 rows)
2026-12-02 00:56:17,162 | INFO | berka.silver | [client] validation VALID_DATE_NULL                      CRITICAL failed 0 of 5369
2026-12-02 00:56:17,163 | INFO | berka.silver | [client] validation VALID_BIRTH_DATE_RANGE               CRITICAL failed 0 of 5369
2026-12-02 00:56:17,163 | INFO | berka.silver | [client] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 5369
2026-12-02 00:56:17,164 | INFO | berka.silver | [client] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 5369
2026-12-02 00:56:24,535 | INFO | berka.silver | [client] saved: silver=5369, quarantine=0 (bronze=5369)
2026-12-02 00:56:26,640 | INFO | berka.silver | Cached client:validated (5369 rows)
2026-12-02 00:56:26,736 | INFO | berka.silver | Unpersisted client:checkpoint2
2026-12-02 00:56:26,841 | INFO | berka.silver | Unpersisted client:checkpoint1
2026-12-02 00:56:26,941 | INFO | berka.silver | Unpersisted client:bronze
2026-12-02 00:56:29,437 | INFO | berka.silver | Cached disp:checkpoint1 (5369 rows)
2026-12-02 00:56:30,078 | INFO | berka.silver | [disp] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 5369
2026-12-02 00:56:30,079 | INFO | berka.silver | [disp] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 5369
2026-12-02 00:56:30,079 | INFO | berka.silver | [disp] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 5369
2026-12-02 00:56:30,080 | INFO | berka.silver | [disp] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 5369
2026-12-02 00:56:30,080 | INFO | berka.silver | [disp] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 5369
2026-12-02 00:56:30,081 | INFO | berka.silver | [disp] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 5369
2026-12-02 00:56:34,126 | INFO | berka.silver | Cached disp:checkpoint2 (5369 rows)
2026-12-02 00:56:34,804 | INFO | berka.silver | [disp] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 5369
2026-12-02 00:56:34,805 | INFO | berka.silver | [disp] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 5369
2026-12-02 00:56:34,807 | INFO | berka.silver | [disp] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 5369
2026-12-02 00:56:34,808 | INFO | berka.silver | [disp] validation VALID_ACCOUNT_OWNER                  CRITICAL failed 0 of 5369
2026-12-02 00:56:41,512 | INFO | berka.silver | [disp] saved: silver=5369, quarantine=0 (bronze=5369)
2026-12-02 00:56:44,720 | INFO | berka.silver | Cached disp:validated (5369 rows)
2026-12-02 00:56:44,849 | INFO | berka.silver | Unpersisted disp:checkpoint2
2026-12-02 00:56:44,992 | INFO | berka.silver | Unpersisted disp:checkpoint1
2026-12-02 00:56:45,147 | INFO | berka.silver | Unpersisted disp:bronze
2026-12-02 00:56:47,483 | INFO | berka.silver | Cached card:checkpoint1 (892 rows)
2026-12-02 00:56:48,079 | INFO | berka.silver | [card] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 892
2026-12-02 00:56:48,080 | INFO | berka.silver | [card] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 892
2026-12-02 00:56:48,080 | INFO | berka.silver | [card] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 892
2026-12-02 00:56:48,081 | INFO | berka.silver | [card] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 892
2026-12-02 00:56:48,082 | INFO | berka.silver | [card] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 892
2026-12-02 00:56:48,082 | INFO | berka.silver | [card] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 892
2026-12-02 00:56:48,082 | INFO | berka.silver | [card] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 892
2026-12-02 00:56:51,670 | INFO | berka.silver | Cached card:checkpoint2 (892 rows)
2026-12-02 00:56:52,299 | INFO | berka.silver | [card] validation VALID_DATE_NULL                      CRITICAL failed 0 of 892
2026-12-02 00:56:52,300 | INFO | berka.silver | [card] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 892
2026-12-02 00:56:52,301 | INFO | berka.silver | [card] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 892
2026-12-02 00:56:52,301 | INFO | berka.silver | [card] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 892
2026-12-02 00:56:52,302 | INFO | berka.silver | [card] validation WARN_EVENT_BEFORE_ACCOUNT_OPEN       WARNING  failed 0 of 892
2026-12-02 00:56:52,302 | INFO | berka.silver | [card] validation WARN_CARD_HOLDER_NOT_OWNER           WARNING  failed 0 of 892
2026-12-02 00:56:59,127 | INFO | berka.silver | [card] saved: silver=892, quarantine=0 (bronze=892)
2026-12-02 00:56:59,224 | INFO | berka.silver | Unpersisted card:checkpoint2
2026-12-02 00:56:59,320 | INFO | berka.silver | Unpersisted card:checkpoint1
2026-12-02 00:56:59,407 | INFO | berka.silver | Unpersisted card:bronze
2026-12-02 00:57:01,791 | INFO | berka.silver | Cached loan:checkpoint1 (682 rows)
2026-12-02 00:57:02,393 | INFO | berka.silver | [loan] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 682
2026-12-02 00:57:02,393 | INFO | berka.silver | [loan] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 682
2026-12-02 00:57:02,394 | INFO | berka.silver | [loan] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 682
2026-12-02 00:57:02,395 | INFO | berka.silver | [loan] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 682
2026-12-02 00:57:02,395 | INFO | berka.silver | [loan] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 682
2026-12-02 00:57:02,395 | INFO | berka.silver | [loan] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 682
2026-12-02 00:57:02,396 | INFO | berka.silver | [loan] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 682
2026-12-02 00:57:02,396 | INFO | berka.silver | [loan] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 682
2026-12-02 00:57:05,810 | INFO | berka.silver | Cached loan:checkpoint2 (682 rows)
2026-12-02 00:57:06,521 | INFO | berka.silver | [loan] validation VALID_DATE_NULL                      CRITICAL failed 0 of 682
2026-12-02 00:57:06,521 | INFO | berka.silver | [loan] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 682
2026-12-02 00:57:06,523 | INFO | berka.silver | [loan] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 682
2026-12-02 00:57:06,523 | INFO | berka.silver | [loan] validation VALID_NEGATIVE_AMOUNT                CRITICAL failed 0 of 682
2026-12-02 00:57:06,524 | INFO | berka.silver | [loan] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 682
2026-12-02 00:57:06,524 | INFO | berka.silver | [loan] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 682
2026-12-02 00:57:06,525 | INFO | berka.silver | [loan] validation WARN_EVENT_BEFORE_ACCOUNT_OPEN       WARNING  failed 0 of 682
2026-12-02 00:57:06,525 | INFO | berka.silver | [loan] validation WARN_LOAN_PAYMENT_MISMATCH           WARNING  failed 0 of 682
2026-12-02 00:57:13,303 | INFO | berka.silver | [loan] saved: silver=682, quarantine=0 (bronze=682)
2026-12-02 00:57:13,411 | INFO | berka.silver | Unpersisted loan:checkpoint2
2026-12-02 00:57:13,515 | INFO | berka.silver | Unpersisted loan:checkpoint1
2026-12-02 00:57:13,641 | INFO | berka.silver | Unpersisted loan:bronze
2026-12-02 00:57:16,340 | INFO | berka.silver | Cached order:checkpoint1 (6471 rows)
2026-12-02 00:57:17,022 | INFO | berka.silver | [order] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 6471
2026-12-02 00:57:17,023 | INFO | berka.silver | [order] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 6471
2026-12-02 00:57:17,023 | INFO | berka.silver | [order] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 6471
2026-12-02 00:57:17,024 | INFO | berka.silver | [order] structure  STRUCT_CONTENT_DUPLICATE             CRITICAL failed 0 of 6471
2026-12-02 00:57:17,025 | INFO | berka.silver | [order] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 6471
2026-12-02 00:57:17,025 | INFO | berka.silver | [order] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 6471
2026-12-02 00:57:17,026 | INFO | berka.silver | [order] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 6471
2026-12-02 00:57:17,026 | INFO | berka.silver | [order] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 6471
2026-12-02 00:57:17,027 | INFO | berka.silver | [order] structure  STRUCT_BAD_BANK_CODE                 CRITICAL failed 0 of 6471
2026-12-02 00:57:20,141 | INFO | berka.silver | Cached order:checkpoint2 (6471 rows)
2026-12-02 00:57:20,761 | INFO | berka.silver | [order] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 6471
2026-12-02 00:57:20,762 | INFO | berka.silver | [order] validation VALID_NEGATIVE_AMOUNT                CRITICAL failed 0 of 6471
2026-12-02 00:57:20,763 | INFO | berka.silver | [order] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 6471
2026-12-02 00:57:20,763 | INFO | berka.silver | [order] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 6471
2026-12-02 00:57:27,736 | INFO | berka.silver | [order] saved: silver=6471, quarantine=0 (bronze=6471)
2026-12-02 00:57:27,841 | INFO | berka.silver | Unpersisted order:checkpoint2
2026-12-02 00:57:27,964 | INFO | berka.silver | Unpersisted order:checkpoint1
2026-12-02 00:57:28,101 | INFO | berka.silver | Unpersisted order:bronze
2026-12-02 00:57:35,589 | INFO | berka.silver | Cached trans:checkpoint1 (1056320 rows)
2026-12-02 00:57:36,309 | INFO | berka.silver | [trans] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,310 | INFO | berka.silver | [trans] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,311 | INFO | berka.silver | [trans] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,311 | WARNING | berka.silver | [trans] structure  STRUCT_CONTENT_DUPLICATE             CRITICAL failed 1 of 1056320
2026-12-02 00:57:36,312 | INFO | berka.silver | [trans] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,313 | INFO | berka.silver | [trans] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,313 | INFO | berka.silver | [trans] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,314 | INFO | berka.silver | [trans] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,315 | INFO | berka.silver | [trans] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 1056320
2026-12-02 00:57:36,316 | INFO | berka.silver | [trans] structure  STRUCT_BAD_BANK_CODE                 CRITICAL failed 0 of 1056320
2026-12-02 00:57:43,898 | INFO | berka.silver | Cached trans:checkpoint2 (1056319 rows)
2026-12-02 00:57:44,689 | INFO | berka.silver | [trans] validation VALID_DATE_NULL                      CRITICAL failed 0 of 1056319
2026-12-02 00:57:44,690 | INFO | berka.silver | [trans] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 1056319
2026-12-02 00:57:44,691 | INFO | berka.silver | [trans] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 1056319
2026-12-02 00:57:44,692 | INFO | berka.silver | [trans] validation VALID_NEGATIVE_AMOUNT                CRITICAL failed 0 of 1056319
2026-12-02 00:57:44,692 | INFO | berka.silver | [trans] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 1056319
2026-12-02 00:57:44,693 | INFO | berka.silver | [trans] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 1056319
2026-12-02 00:57:44,694 | INFO | berka.silver | [trans] validation WARN_EVENT_BEFORE_ACCOUNT_OPEN       WARNING  failed 0 of 1056319
2026-12-02 00:57:44,694 | INFO | berka.silver | [trans] validation WARN_TYPE_RECODED                    WARNING  failed 16666 of 1056319
2026-12-02 00:57:52,414 | INFO | berka.silver | [trans] saved: silver=1056319, quarantine=1 (bronze=1056320)
2026-12-02 00:57:52,521 | INFO | berka.silver | Unpersisted trans:checkpoint2
2026-12-02 00:57:52,634 | INFO | berka.silver | Unpersisted trans:checkpoint1
2026-12-02 00:57:52,908 | INFO | berka.silver | Unpersisted trans:bronze
2026-12-02 00:57:56,244 | INFO | berka.silver | Appended 100 rows to the DQ run log
2026-12-02 00:57:56,326 | INFO | berka.silver | Unpersisted district:validated
2026-12-02 00:57:56,418 | INFO | berka.silver | Unpersisted account:validated
2026-12-02 00:57:56,504 | INFO | berka.silver | Unpersisted client:validated
2026-12-02 00:57:56,607 | INFO | berka.silver | Unpersisted disp:validated
2026-12-02 00:57:56,608 | INFO | berka.silver | Silver reconciliation
entity         bronze     silver quarantine    q_pct  status
district           77         77          0   0.000%  OK
account         4,500      4,500          0   0.000%  OK
client          5,369      5,369          0   0.000%  OK
disp            5,369      5,369          0   0.000%  OK
card              892        892          0   0.000%  OK
loan              682        682          0   0.000%  OK
order           6,471      6,471          0   0.000%  OK
trans       1,056,320  1,056,319          1   0.000%  OK
2026-12-02 00:57:56,608 | INFO | berka.silver | Silver run finished, pipeline_run_id=cde8e819-c10a-404a-878c-1f105cd4e7e7
```
