# Bronze Layer Ingestion Log

| Field | Value |
|---|---|
| Pipeline run ID | `f166a1a5-477c-49ec-aca7-38660640d420` |
| Started | 2026-12-02 00:53:48,219 |
| Finished | 2026-12-02 00:55:00,065 |
| Duration | ~1 min 12 s |
| Ingestion timestamp | 2026-12-02 00:54:02.056343 |
| Target schema | `berka_data_pipeline.bronze_layer` |
| Source volume | `/Volumes/berka_data_pipeline/bronze_layer/data_source` |
| Source files | 8 (ACCOUNT, CARD, CLIENT, DISP, DISTRICT, LOAN, ORDER, TRANS — all `.csv`, delimiter `;`) |
| Overall status | ✅ All 8 tables OK, 0 corrupt rows |

## Bronze Summary

| Table | Source file | Rows | Columns | Corrupt | Status |
|---|---|---:|---:|---:|---|
| `berka_data_pipeline`.`bronze_layer`.`bronze_account` | ACCOUNT.csv | 4,500 | 4 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_client` | CLIENT.csv | 5,369 | 3 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_disp` | DISP.csv | 5,369 | 4 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_order` | ORDER.csv | 6,471 | 6 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_trans` | TRANS.csv | 1,056,320 | 10 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_loan` | LOAN.csv | 682 | 7 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_card` | CARD.csv | 892 | 4 | 0 | OK |
| `berka_data_pipeline`.`bronze_layer`.`bronze_district` | DISTRICT.csv | 77 | 16 | 0 | OK |

## Full Log

```text
2026-12-02 00:53:48,219 | INFO | berka.bronze | Bronze run started, pipeline_run_id=f166a1a5-477c-49ec-aca7-38660640d420
2026-12-02 00:53:57,634 | INFO | berka.bronze | Schema ready: berka_data_pipeline.bronze_layer
2026-12-02 00:54:01,826 | INFO | berka.bronze | Volume /Volumes/berka_data_pipeline/bronze_layer/data_source contains 8 file(s): ACCOUNT.csv, CARD.csv, CLIENT.csv, DISP.csv, DISTRICT.csv, LOAN.csv, ORDER.csv, TRANS.csv
2026-12-02 00:54:02,404 | INFO | berka.bronze | Ingestion timestamp for this run: 2026-12-02 00:54:02.056343
2026-12-02 00:54:09,142 | INFO | berka.bronze | [account] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/ACCOUNT.csv: delimiter=';', columns=4, rows=4500
2026-12-02 00:54:18,465 | INFO | berka.bronze | [account] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_account`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/ACCOUNT.csv, delimiter=';', columns=4, rows=4500, corrupt=0
2026-12-02 00:54:20,061 | INFO | berka.bronze | [client] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/CLIENT.csv: delimiter=';', columns=3, rows=5369
2026-12-02 00:54:24,680 | INFO | berka.bronze | [client] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_client`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/CLIENT.csv, delimiter=';', columns=3, rows=5369, corrupt=0
2026-12-02 00:54:26,177 | INFO | berka.bronze | [disp] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/DISP.csv: delimiter=';', columns=4, rows=5369
2026-12-02 00:54:30,362 | INFO | berka.bronze | [disp] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_disp`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/DISP.csv, delimiter=';', columns=4, rows=5369, corrupt=0
2026-12-02 00:54:31,895 | INFO | berka.bronze | [order] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/ORDER.csv: delimiter=';', columns=6, rows=6471
2026-12-02 00:54:36,142 | INFO | berka.bronze | [order] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_order`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/ORDER.csv, delimiter=';', columns=6, rows=6471, corrupt=0
2026-12-02 00:54:37,751 | INFO | berka.bronze | [trans] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/TRANS.csv: delimiter=';', columns=10, rows=1056320
2026-12-02 00:54:44,397 | INFO | berka.bronze | [trans] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_trans`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/TRANS.csv, delimiter=';', columns=10, rows=1056320, corrupt=0
2026-12-02 00:54:45,778 | INFO | berka.bronze | [loan] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/LOAN.csv: delimiter=';', columns=7, rows=682
2026-12-02 00:54:49,614 | INFO | berka.bronze | [loan] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_loan`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/LOAN.csv, delimiter=';', columns=7, rows=682, corrupt=0
2026-12-02 00:54:50,897 | INFO | berka.bronze | [card] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/CARD.csv: delimiter=';', columns=4, rows=892
2026-12-02 00:54:54,552 | INFO | berka.bronze | [card] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_card`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/CARD.csv, delimiter=';', columns=4, rows=892, corrupt=0
2026-12-02 00:54:55,912 | INFO | berka.bronze | [district] read dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/DISTRICT.csv: delimiter=';', columns=16, rows=77
2026-12-02 00:55:00,064 | INFO | berka.bronze | [district] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_district`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/DISTRICT.csv, delimiter=';', columns=16, rows=77, corrupt=0
2026-12-02 00:55:00,065 | INFO | berka.bronze | Bronze summary
table                                                         rows  columns  corrupt  status
--------------------------------------------------------------------------------------------
`berka_data_pipeline`.`bronze_layer`.`bronze_account`        4,500        4        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_client`         5,369        3        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_disp`           5,369        4        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_order`          6,471        6        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_trans`      1,056,320       10        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_loan`             682        7        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_card`             892        4        0  OK
`berka_data_pipeline`.`bronze_layer`.`bronze_district`          77       16        0  OK
2026-12-02 00:55:00,065 | INFO | berka.bronze | Bronze run finished, pipeline_run_id=f166a1a5-477c-49ec-aca7-38660640d420
```
