#Bronze_log.md



ka.bronze | [account] wrote `berka_data_pipeline`.`bronze_layer`.`bronze_account`: file=dbfs:/Volumes/berka_data_pipeline/bronze_layer/data_source/ACCOUNT.csv, delimiter=';', columns=4, rows=4500, corrupt=0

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
