2026-12-01 18:05:53,621 | INFO | berka.silver | Spark setting spark.sql.legacy.timeParserPolicy = CORRECTED
2026-12-01 18:05:57,761 | INFO | berka.silver | Silver run started, pipeline_run_id=f5545487-4873-4524-aef9-8b136895dfe3
2026-12-01 18:06:14,379 | INFO | berka.silver | Cached district:bronze (77 rows)
2026-12-01 18:06:14,380 | INFO | berka.silver | [district] extracted 77 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_district`
2026-12-01 18:06:18,165 | INFO | berka.silver | Cached account:bronze (4500 rows)
2026-12-01 18:06:18,165 | INFO | berka.silver | [account] extracted 4500 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_account`
2026-12-01 18:06:21,489 | INFO | berka.silver | Cached client:bronze (5369 rows)
2026-12-01 18:06:21,490 | INFO | berka.silver | [client] extracted 5369 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_client`
2026-12-01 18:06:24,707 | INFO | berka.silver | Cached disp:bronze (5369 rows)
2026-12-01 18:06:24,707 | INFO | berka.silver | [disp] extracted 5369 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_disp`
2026-12-01 18:06:27,987 | INFO | berka.silver | Cached card:bronze (892 rows)
2026-12-01 18:06:27,988 | INFO | berka.silver | [card] extracted 892 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_card`
2026-12-01 18:06:31,777 | INFO | berka.silver | Cached loan:bronze (682 rows)
2026-12-01 18:06:31,778 | INFO | berka.silver | [loan] extracted 682 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_loan`
2026-12-01 18:06:34,868 | INFO | berka.silver | Cached order:bronze (6471 rows)
2026-12-01 18:06:34,869 | INFO | berka.silver | [order] extracted 6471 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_order`
2026-12-01 18:06:39,492 | INFO | berka.silver | Cached trans:bronze (1056320 rows)
2026-12-01 18:06:39,493 | INFO | berka.silver | [trans] extracted 1056320 rows from `berka_data_pipeline`.`bronze_layer`.`bronze_trans`
2026-12-01 18:06:43,443 | INFO | berka.silver | Cached district:checkpoint1 (77 rows)
2026-12-01 18:06:44,265 | INFO | berka.silver | [district] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 77
2026-12-01 18:06:44,266 | INFO | berka.silver | [district] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 77
2026-12-01 18:06:44,266 | INFO | berka.silver | [district] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 77
2026-12-01 18:06:44,266 | INFO | berka.silver | [district] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 77
2026-12-01 18:06:44,267 | INFO | berka.silver | [district] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 77
2026-12-01 18:06:44,267 | INFO | berka.silver | [district] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 77
2026-12-01 18:06:44,268 | INFO | berka.silver | [district] structure  STRUCT_NOT_DECIMAL_OR_MISSING_TOKEN  CRITICAL failed 0 of 77
2026-12-01 18:06:49,083 | INFO | berka.silver | Cached district:checkpoint2 (77 rows)
2026-12-01 18:06:49,909 | INFO | berka.silver | [district] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 77
2026-12-01 18:07:00,513 | INFO | berka.silver | [district] saved: silver=77, quarantine=0 (bronze=77)
2026-12-01 18:07:03,086 | INFO | berka.silver | Cached district:validated (77 rows)
2026-12-01 18:07:03,238 | INFO | berka.silver | Unpersisted district:checkpoint2
2026-12-01 18:07:03,347 | INFO | berka.silver | Unpersisted district:checkpoint1
2026-12-01 18:07:03,537 | INFO | berka.silver | Unpersisted district:bronze
2026-12-01 18:07:06,461 | INFO | berka.silver | Cached account:checkpoint1 (4500 rows)
2026-12-01 18:07:07,176 | INFO | berka.silver | [account] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 4500
2026-12-01 18:07:07,177 | INFO | berka.silver | [account] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 4500
2026-12-01 18:07:07,178 | INFO | berka.silver | [account] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 4500
2026-12-01 18:07:07,178 | INFO | berka.silver | [account] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 4500
2026-12-01 18:07:07,178 | INFO | berka.silver | [account] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 4500
2026-12-01 18:07:07,179 | INFO | berka.silver | [account] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 4500
2026-12-01 18:07:07,180 | INFO | berka.silver | [account] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 4500
2026-12-01 18:07:10,833 | INFO | berka.silver | Cached account:checkpoint2 (4500 rows)
2026-12-01 18:07:11,658 | INFO | berka.silver | [account] validation VALID_DATE_NULL                      CRITICAL failed 0 of 4500
2026-12-01 18:07:11,659 | INFO | berka.silver | [account] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 4500
2026-12-01 18:07:11,659 | INFO | berka.silver | [account] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 4500
2026-12-01 18:07:11,660 | INFO | berka.silver | [account] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 4500
2026-12-01 18:07:11,660 | INFO | berka.silver | [account] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 4500
2026-12-01 18:07:19,271 | INFO | berka.silver | [account] saved: silver=4500, quarantine=0 (bronze=4500)
2026-12-01 18:07:21,612 | INFO | berka.silver | Cached account:validated (4500 rows)
2026-12-01 18:07:21,715 | INFO | berka.silver | Unpersisted account:checkpoint2
2026-12-01 18:07:21,847 | INFO | berka.silver | Unpersisted account:checkpoint1
2026-12-01 18:07:22,034 | INFO | berka.silver | Unpersisted account:bronze
2026-12-01 18:07:24,808 | INFO | berka.silver | Cached client:checkpoint1 (5369 rows)
2026-12-01 18:07:25,532 | INFO | berka.silver | [client] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 5369
2026-12-01 18:07:25,532 | INFO | berka.silver | [client] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 5369
2026-12-01 18:07:25,533 | INFO | berka.silver | [client] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 5369
2026-12-01 18:07:25,533 | INFO | berka.silver | [client] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 5369
2026-12-01 18:07:25,534 | INFO | berka.silver | [client] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 5369
2026-12-01 18:07:25,534 | INFO | berka.silver | [client] structure  STRUCT_BAD_BIRTH_NUMBER              CRITICAL failed 0 of 5369
2026-12-01 18:07:28,991 | INFO | berka.silver | Cached client:checkpoint2 (5369 rows)
2026-12-01 18:07:29,664 | INFO | berka.silver | [client] validation VALID_DATE_NULL                      CRITICAL failed 0 of 5369
2026-12-01 18:07:29,665 | INFO | berka.silver | [client] validation VALID_BIRTH_DATE_RANGE               CRITICAL failed 0 of 5369
2026-12-01 18:07:29,666 | INFO | berka.silver | [client] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 5369
2026-12-01 18:07:29,667 | INFO | berka.silver | [client] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 5369
2026-12-01 18:07:36,784 | INFO | berka.silver | [client] saved: silver=5369, quarantine=0 (bronze=5369)
2026-12-01 18:07:39,231 | INFO | berka.silver | Cached client:validated (5369 rows)
2026-12-01 18:07:39,339 | INFO | berka.silver | Unpersisted client:checkpoint2
2026-12-01 18:07:39,445 | INFO | berka.silver | Unpersisted client:checkpoint1
2026-12-01 18:07:39,580 | INFO | berka.silver | Unpersisted client:bronze
2026-12-01 18:07:42,272 | INFO | berka.silver | Cached disp:checkpoint1 (5369 rows)
2026-12-01 18:07:42,931 | INFO | berka.silver | [disp] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 5369
2026-12-01 18:07:42,932 | INFO | berka.silver | [disp] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 5369
2026-12-01 18:07:42,932 | INFO | berka.silver | [disp] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 5369
2026-12-01 18:07:42,933 | INFO | berka.silver | [disp] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 5369
2026-12-01 18:07:42,933 | INFO | berka.silver | [disp] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 5369
2026-12-01 18:07:42,934 | INFO | berka.silver | [disp] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 5369
2026-12-01 18:07:47,031 | INFO | berka.silver | Cached disp:checkpoint2 (5369 rows)
2026-12-01 18:07:47,713 | INFO | berka.silver | [disp] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 5369
2026-12-01 18:07:47,714 | INFO | berka.silver | [disp] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 5369
2026-12-01 18:07:47,714 | INFO | berka.silver | [disp] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 5369
2026-12-01 18:07:47,714 | INFO | berka.silver | [disp] validation VALID_ACCOUNT_OWNER                  CRITICAL failed 0 of 5369
2026-12-01 18:07:55,660 | INFO | berka.silver | [disp] saved: silver=5369, quarantine=0 (bronze=5369)
2026-12-01 18:07:58,070 | INFO | berka.silver | Cached disp:validated (5369 rows)
2026-12-01 18:07:58,192 | INFO | berka.silver | Unpersisted disp:checkpoint2
2026-12-01 18:07:58,327 | INFO | berka.silver | Unpersisted disp:checkpoint1
2026-12-01 18:07:58,443 | INFO | berka.silver | Unpersisted disp:bronze
2026-12-01 18:08:00,931 | INFO | berka.silver | Cached card:checkpoint1 (892 rows)
2026-12-01 18:08:01,577 | INFO | berka.silver | [card] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 892
2026-12-01 18:08:01,578 | INFO | berka.silver | [card] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 892
2026-12-01 18:08:01,578 | INFO | berka.silver | [card] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 892
2026-12-01 18:08:01,579 | INFO | berka.silver | [card] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 892
2026-12-01 18:08:01,579 | INFO | berka.silver | [card] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 892
2026-12-01 18:08:01,580 | INFO | berka.silver | [card] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 892
2026-12-01 18:08:01,580 | INFO | berka.silver | [card] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 892
2026-12-01 18:08:05,504 | INFO | berka.silver | Cached card:checkpoint2 (892 rows)
2026-12-01 18:08:06,189 | INFO | berka.silver | [card] validation VALID_DATE_NULL                      CRITICAL failed 0 of 892
2026-12-01 18:08:06,190 | INFO | berka.silver | [card] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 892
2026-12-01 18:08:06,191 | INFO | berka.silver | [card] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 892
2026-12-01 18:08:06,191 | INFO | berka.silver | [card] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 892
2026-12-01 18:08:06,192 | INFO | berka.silver | [card] validation WARN_EVENT_BEFORE_ACCOUNT_OPEN       WARNING  failed 0 of 892
2026-12-01 18:08:06,193 | INFO | berka.silver | [card] validation WARN_CARD_HOLDER_NOT_OWNER           WARNING  failed 0 of 892
2026-12-01 18:08:13,316 | INFO | berka.silver | [card] saved: silver=892, quarantine=0 (bronze=892)
2026-12-01 18:08:13,436 | INFO | berka.silver | Unpersisted card:checkpoint2
2026-12-01 18:08:13,540 | INFO | berka.silver | Unpersisted card:checkpoint1
2026-12-01 18:08:13,644 | INFO | berka.silver | Unpersisted card:bronze
2026-12-01 18:08:16,415 | INFO | berka.silver | Cached loan:checkpoint1 (682 rows)
2026-12-01 18:08:17,188 | INFO | berka.silver | [loan] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 682
2026-12-01 18:08:17,189 | INFO | berka.silver | [loan] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 682
2026-12-01 18:08:17,189 | INFO | berka.silver | [loan] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 682
2026-12-01 18:08:17,190 | INFO | berka.silver | [loan] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 682
2026-12-01 18:08:17,190 | INFO | berka.silver | [loan] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 682
2026-12-01 18:08:17,191 | INFO | berka.silver | [loan] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 682
2026-12-01 18:08:17,191 | INFO | berka.silver | [loan] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 682
2026-12-01 18:08:17,191 | INFO | berka.silver | [loan] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 682
2026-12-01 18:08:20,832 | INFO | berka.silver | Cached loan:checkpoint2 (682 rows)
2026-12-01 18:08:21,536 | INFO | berka.silver | [loan] validation VALID_DATE_NULL                      CRITICAL failed 0 of 682
2026-12-01 18:08:21,537 | INFO | berka.silver | [loan] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 682
2026-12-01 18:08:21,537 | INFO | berka.silver | [loan] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 682
2026-12-01 18:08:21,538 | INFO | berka.silver | [loan] validation VALID_NEGATIVE_AMOUNT                CRITICAL failed 0 of 682
2026-12-01 18:08:21,538 | INFO | berka.silver | [loan] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 682
2026-12-01 18:08:21,539 | INFO | berka.silver | [loan] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 682
2026-12-01 18:08:21,539 | INFO | berka.silver | [loan] validation WARN_EVENT_BEFORE_ACCOUNT_OPEN       WARNING  failed 0 of 682
2026-12-01 18:08:21,540 | INFO | berka.silver | [loan] validation WARN_LOAN_PAYMENT_MISMATCH           WARNING  failed 0 of 682
2026-12-01 18:08:28,508 | INFO | berka.silver | [loan] saved: silver=682, quarantine=0 (bronze=682)
2026-12-01 18:08:28,621 | INFO | berka.silver | Unpersisted loan:checkpoint2
2026-12-01 18:08:28,724 | INFO | berka.silver | Unpersisted loan:checkpoint1
2026-12-01 18:08:28,824 | INFO | berka.silver | Unpersisted loan:bronze
2026-12-01 18:08:31,655 | INFO | berka.silver | Cached order:checkpoint1 (6471 rows)
2026-12-01 18:08:32,321 | INFO | berka.silver | [order] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 6471
2026-12-01 18:08:32,322 | INFO | berka.silver | [order] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 6471
2026-12-01 18:08:32,323 | INFO | berka.silver | [order] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 6471
2026-12-01 18:08:32,323 | INFO | berka.silver | [order] structure  STRUCT_CONTENT_DUPLICATE             CRITICAL failed 0 of 6471
2026-12-01 18:08:32,324 | INFO | berka.silver | [order] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 6471
2026-12-01 18:08:32,325 | INFO | berka.silver | [order] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 6471
2026-12-01 18:08:32,325 | INFO | berka.silver | [order] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 6471
2026-12-01 18:08:32,326 | INFO | berka.silver | [order] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 6471
2026-12-01 18:08:32,326 | INFO | berka.silver | [order] structure  STRUCT_BAD_BANK_CODE                 CRITICAL failed 0 of 6471
2026-12-01 18:08:35,752 | INFO | berka.silver | Cached order:checkpoint2 (6471 rows)
2026-12-01 18:08:36,482 | INFO | berka.silver | [order] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 6471
2026-12-01 18:08:36,483 | INFO | berka.silver | [order] validation VALID_NEGATIVE_AMOUNT                CRITICAL failed 0 of 6471
2026-12-01 18:08:36,483 | INFO | berka.silver | [order] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 6471
2026-12-01 18:08:36,484 | INFO | berka.silver | [order] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 6471
2026-12-01 18:08:43,739 | INFO | berka.silver | [order] saved: silver=6471, quarantine=0 (bronze=6471)
2026-12-01 18:08:43,851 | INFO | berka.silver | Unpersisted order:checkpoint2
2026-12-01 18:08:43,947 | INFO | berka.silver | Unpersisted order:checkpoint1
2026-12-01 18:08:44,048 | INFO | berka.silver | Unpersisted order:bronze
2026-12-01 18:08:52,111 | INFO | berka.silver | Cached trans:checkpoint1 (1056320 rows)
2026-12-01 18:08:52,906 | INFO | berka.silver | [trans] structure  STRUCT_CORRUPT_RECORD                CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,907 | INFO | berka.silver | [trans] structure  STRUCT_PK_NULL                       CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,907 | INFO | berka.silver | [trans] structure  STRUCT_PK_DUPLICATE                  CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,908 | WARNING | berka.silver | [trans] structure  STRUCT_CONTENT_DUPLICATE             CRITICAL failed 1 of 1056320
2026-12-01 18:08:52,908 | INFO | berka.silver | [trans] structure  STRUCT_REQUIRED_NULL                 CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,908 | INFO | berka.silver | [trans] structure  STRUCT_NOT_INTEGER                   CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,909 | INFO | berka.silver | [trans] structure  STRUCT_NOT_DECIMAL                   CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,910 | INFO | berka.silver | [trans] structure  STRUCT_BAD_DATE                      CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,910 | INFO | berka.silver | [trans] structure  STRUCT_DOMAIN                        CRITICAL failed 0 of 1056320
2026-12-01 18:08:52,911 | INFO | berka.silver | [trans] structure  STRUCT_BAD_BANK_CODE                 CRITICAL failed 0 of 1056320
2026-12-01 18:09:00,975 | INFO | berka.silver | Cached trans:checkpoint2 (1056319 rows)
2026-12-01 18:09:01,758 | INFO | berka.silver | [trans] validation VALID_DATE_NULL                      CRITICAL failed 0 of 1056319
2026-12-01 18:09:01,759 | INFO | berka.silver | [trans] validation VALID_DATE_RANGE                     CRITICAL failed 0 of 1056319
2026-12-01 18:09:01,759 | INFO | berka.silver | [trans] validation VALID_UNMAPPED_CODE                  CRITICAL failed 0 of 1056319
2026-12-01 18:09:01,760 | INFO | berka.silver | [trans] validation VALID_NEGATIVE_AMOUNT                CRITICAL failed 0 of 1056319
2026-12-01 18:09:01,760 | INFO | berka.silver | [trans] validation VALID_PK_DUPLICATE                   CRITICAL failed 0 of 1056319
2026-12-01 18:09:01,761 | INFO | berka.silver | [trans] validation VALID_FK_ORPHAN                      CRITICAL failed 0 of 1056319
2026-12-01 18:09:01,761 | INFO | berka.silver | [trans] validation WARN_EVENT_BEFORE_ACCOUNT_OPEN       WARNING  failed 0 of 1056319
2026-12-01 18:09:01,762 | INFO | berka.silver | [trans] validation WARN_TYPE_RECODED                    WARNING  failed 16666 of 1056319
2026-12-01 18:09:09,953 | INFO | berka.silver | [trans] saved: silver=1056319, quarantine=1 (bronze=1056320)
2026-12-01 18:09:10,092 | INFO | berka.silver | Unpersisted trans:checkpoint2
2026-12-01 18:09:10,203 | INFO | berka.silver | Unpersisted trans:checkpoint1
2026-12-01 18:09:10,336 | INFO | berka.silver | Unpersisted trans:bronze
2026-12-01 18:09:13,331 | INFO | berka.silver | Appended 100 rows to the DQ run log
2026-12-01 18:09:13,417 | INFO | berka.silver | Unpersisted district:validated
2026-12-01 18:09:13,514 | INFO | berka.silver | Unpersisted account:validated
2026-12-01 18:09:13,613 | INFO | berka.silver | Unpersisted client:validated
2026-12-01 18:09:13,722 | INFO | berka.silver | Unpersisted disp:validated
2026-12-01 18:09:13,723 | INFO | berka.silver | Silver reconciliation
entity         bronze     silver quarantine    q_pct  status
district           77         77          0   0.000%  OK
account         4,500      4,500          0   0.000%  OK
client          5,369      5,369          0   0.000%  OK
disp            5,369      5,369          0   0.000%  OK
card              892        892          0   0.000%  OK
loan              682        682          0   0.000%  OK
order           6,471      6,471          0   0.000%  OK
trans       1,056,320  1,056,319          1   0.000%  OK
2026-12-01 18:09:13,723 | INFO | berka.silver | Silver run finished, pipeline_run_id=f5545487-4873-4524-aef9-8b136895dfe3
