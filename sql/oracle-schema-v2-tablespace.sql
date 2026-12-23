-- 可选。把第二版监控表放进 R86S_LOGS 表空间，在建表后、开始导入前执行一次，此时表还是空的。
-- detail_json 与指标列分开存放，按列统计时不用读取它。
ALTER TABLE r86s_batch MOVE TABLESPACE r86s_logs;
ALTER TABLE r86s_sample MOVE TABLESPACE r86s_logs
    LOB (detail_json) STORE AS (TABLESPACE r86s_logs DISABLE STORAGE IN ROW);
ALTER TABLE r86s_if_counter MOVE TABLESPACE r86s_logs;
ALTER TABLE r86s_flow MOVE TABLESPACE r86s_logs;
ALTER TABLE r86s_log_event MOVE TABLESPACE r86s_logs
    LOB (record_json) STORE AS (TABLESPACE r86s_logs);

ALTER INDEX r86s_batch_pk REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_batch_time REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_sample_pk REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_sample_time REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_if_counter_pk REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_flow_window REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_log_event_pk REBUILD TABLESPACE r86s_logs;
ALTER INDEX r86s_log_event_time REBUILD TABLESPACE r86s_logs;
