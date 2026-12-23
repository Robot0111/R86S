-- 监控历史表第二版。使用监控数据库账号 BLOG 在 ORCLPDB1 中执行一次。表名与旧表不同，可以并存。
-- 要放进单独的表空间时，建表后、开始导入前再执行 oracle-schema-v2-tablespace.sql。
CREATE TABLE r86s_batch (
    host_id            VARCHAR2(128 CHAR) NOT NULL,
    batch_id           VARCHAR2(64 CHAR) NOT NULL,
    sha256             VARCHAR2(64 CHAR) NOT NULL,
    sealed_ms          NUMBER(19) NOT NULL,
    imported_ms        NUMBER(19) NOT NULL,
    event_count        NUMBER(10) NOT NULL,
    stored_event_count NUMBER(10) NOT NULL,
    sample_count       NUMBER(10) NOT NULL,
    CONSTRAINT r86s_batch_pk PRIMARY KEY (host_id, batch_id)
);

CREATE INDEX r86s_batch_time ON r86s_batch (host_id, sealed_ms);

CREATE TABLE r86s_sample (
    host_id        VARCHAR2(128 CHAR) NOT NULL,
    sample_id      VARCHAR2(32 CHAR) NOT NULL,
    sampled_ms     NUMBER(19) NOT NULL,
    window_ms      NUMBER(19) NOT NULL,
    boot_id        VARCHAR2(64 CHAR),
    cpu_pct        NUMBER,
    iowait_pct     NUMBER,
    load1          NUMBER,
    mem_avail      NUMBER(19),
    swap_total     NUMBER(19),
    swap_free      NUMBER(19),
    temperature    NUMBER,
    overlay_free   NUMBER(19),
    docker_free    NUMBER(19),
    archive_free   NUMBER(19),
    disk_await     NUMBER,
    conntrack_pct  NUMBER,
    wan_up         NUMBER(1),
    eth0_up        NUMBER(1),
    eth2_up        NUMBER(1),
    has_errors     NUMBER(1) NOT NULL,
    flow_state     NUMBER(1),
    proxy_source   VARCHAR2(16 CHAR),
    proxy_rx_bytes NUMBER(19),
    proxy_tx_bytes NUMBER(19),
    detail_json    CLOB NOT NULL,
    CONSTRAINT r86s_sample_pk PRIMARY KEY (host_id, sample_id)
);

CREATE INDEX r86s_sample_time ON r86s_sample (host_id, sampled_ms);

CREATE TABLE r86s_if_counter (
    host_id    VARCHAR2(128 CHAR) NOT NULL,
    sampled_ms NUMBER(19) NOT NULL,
    sample_id  VARCHAR2(32 CHAR) NOT NULL,
    if_name    VARCHAR2(80 CHAR) NOT NULL,
    counter_id VARCHAR2(512 CHAR),
    ifindex    NUMBER(19),
    rx_bytes   NUMBER(19) NOT NULL,
    tx_bytes   NUMBER(19) NOT NULL,
    CONSTRAINT r86s_if_counter_pk PRIMARY KEY (host_id, sampled_ms, sample_id, if_name)
);

CREATE TABLE r86s_flow (
    host_id            VARCHAR2(128 CHAR) NOT NULL,
    window_ms          NUMBER(19) NOT NULL,
    scope              VARCHAR2(8 CHAR) NOT NULL,
    region             VARCHAR2(8 CHAR) NOT NULL,
    route              VARCHAR2(8 CHAR) NOT NULL,
    client_ip          VARCHAR2(45 CHAR) NOT NULL,
    client_mac         VARCHAR2(17 CHAR),
    client_hostname    VARCHAR2(253 CHAR),
    target_ip          VARCHAR2(45 CHAR),
    target_port        NUMBER(5),
    protocol           VARCHAR2(16 CHAR),
    target_name        VARCHAR2(253 CHAR),
    target_name_source VARCHAR2(16 CHAR),
    rx_bytes           NUMBER(19) NOT NULL,
    tx_bytes           NUMBER(19) NOT NULL
);

CREATE INDEX r86s_flow_window ON r86s_flow (host_id, window_ms);

CREATE TABLE r86s_log_event (
    host_id     VARCHAR2(128 CHAR) NOT NULL,
    event_id    VARCHAR2(64 CHAR) NOT NULL,
    observed_ms NUMBER(19) NOT NULL,
    category    VARCHAR2(32 CHAR) NOT NULL,
    event_type  VARCHAR2(32 CHAR) NOT NULL,
    severity    VARCHAR2(16 CHAR) NOT NULL,
    log_source  VARCHAR2(512 CHAR),
    preview     VARCHAR2(512 CHAR),
    record_json CLOB NOT NULL,
    CONSTRAINT r86s_log_event_pk PRIMARY KEY (host_id, event_id)
);

CREATE INDEX r86s_log_event_time ON r86s_log_event (host_id, observed_ms, event_id);

COMMENT ON TABLE r86s_batch IS 'AWS 已确认且 Oracle 已完成事务提交的归档批次';
COMMENT ON COLUMN r86s_batch.host_id IS '采集主机标识，与 batch_id 组成主键';
COMMENT ON COLUMN r86s_batch.batch_id IS '采集器生成的归档批次标识，用于识别已提交的批次';
COMMENT ON COLUMN r86s_batch.sha256 IS '归档压缩包的 SHA-256 摘要，用于与 AWS 确认记录核对';
COMMENT ON COLUMN r86s_batch.sealed_ms IS '采集器封存该批次的时间，UTC Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_batch.imported_ms IS '写入该批导入确认记录的时间，UTC Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_batch.event_count IS '归档内的日志总条数，包含未入库的噪声和被去重的记录';
COMMENT ON COLUMN r86s_batch.stored_event_count IS '过滤噪声后写入 r86s_log_event 的条数，包含被去重的记录';
COMMENT ON COLUMN r86s_batch.sample_count IS '归档内的指标样本总数，包含被去重的记录';

COMMENT ON TABLE r86s_sample IS 'R86S 系统指标样本，通常每 30 秒采集一次';
COMMENT ON COLUMN r86s_sample.host_id IS '采集主机标识，与 sample_id 组成主键';
COMMENT ON COLUMN r86s_sample.sample_id IS '采集器生成的样本标识，用于重复导入时去重';
COMMENT ON COLUMN r86s_sample.sampled_ms IS '采样时间，UTC Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_sample.window_ms IS '样本所属的 UTC 五分钟窗口起点，Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_sample.boot_id IS '采样时的系统启动标识，重启后网口计数从头开始';
COMMENT ON COLUMN r86s_sample.cpu_pct IS '两次采样间的 CPU 忙碌占比，单位百分比，不含 I/O 等待';
COMMENT ON COLUMN r86s_sample.iowait_pct IS '两次采样间的 CPU I/O 等待占比，单位百分比';
COMMENT ON COLUMN r86s_sample.load1 IS '1 分钟平均负载';
COMMENT ON COLUMN r86s_sample.mem_avail IS 'Linux MemAvailable，可用内存估算值，单位字节';
COMMENT ON COLUMN r86s_sample.swap_total IS 'Swap 总量，未配置时为 0，单位字节';
COMMENT ON COLUMN r86s_sample.swap_free IS 'Swap 剩余量，单位字节';
COMMENT ON COLUMN r86s_sample.temperature IS '本次采样中各传感器的最高温度，单位摄氏度';
COMMENT ON COLUMN r86s_sample.overlay_free IS '/overlay 所在文件系统的剩余空间，单位字节';
COMMENT ON COLUMN r86s_sample.docker_free IS '/docker 所在文件系统的剩余空间，单位字节';
COMMENT ON COLUMN r86s_sample.archive_free IS '/fourT 所在文件系统的剩余空间，单位字节';
COMMENT ON COLUMN r86s_sample.disk_await IS '本次采样中各磁盘平均 I/O 耗时的最大值，单位毫秒';
COMMENT ON COLUMN r86s_sample.conntrack_pct IS '连接跟踪表使用率，当前条目数除以上限再乘以 100';
COMMENT ON COLUMN r86s_sample.wan_up IS 'WAN 状态，1 为在线，0 为离线，NULL 为未知';
COMMENT ON COLUMN r86s_sample.eth0_up IS 'eth0 链路状态，1 为 up，0 为 down 或 lowerlayerdown，NULL 为未知';
COMMENT ON COLUMN r86s_sample.eth2_up IS 'eth2 链路状态，1 为 up，0 为 down 或 lowerlayerdown，NULL 为未知';
COMMENT ON COLUMN r86s_sample.has_errors IS '本次采样的错误标志，1 表示 errors 对象非空，0 表示没有上报错误';
COMMENT ON COLUMN r86s_sample.flow_state IS '设备流量的采集状态，0 为完整，1 为部分，NULL 为没有可用数据';
COMMENT ON COLUMN r86s_sample.proxy_source IS 'AWS 流量来源，counter 为 Xray 出站计数，counter_partial 为不完整的计数，estimate 为按设备流量推算，NULL 为没有数据';
COMMENT ON COLUMN r86s_sample.proxy_rx_bytes IS '本次采样区间经 AWS 接收的字节数';
COMMENT ON COLUMN r86s_sample.proxy_tx_bytes IS '本次采样区间经 AWS 发送的字节数';
COMMENT ON COLUMN r86s_sample.detail_json IS '归档样本 JSON，去掉已拆到其他表的 client_traffic 和 network，查询接口不读取';

COMMENT ON TABLE r86s_if_counter IS '每次采样的网口累计计数，流量历史由相邻样本差分得到';
COMMENT ON COLUMN r86s_if_counter.host_id IS '采集主机标识';
COMMENT ON COLUMN r86s_if_counter.sampled_ms IS '采样时间，UTC Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_if_counter.sample_id IS '所属样本，对应 r86s_sample.sample_id';
COMMENT ON COLUMN r86s_if_counter.if_name IS '网口、逻辑链路或命名计数器，例如 pppoe-wan、xray:proxy';
COMMENT ON COLUMN r86s_if_counter.counter_id IS '计数器实例标识，变化时不与上一次采样差分';
COMMENT ON COLUMN r86s_if_counter.ifindex IS '内核网口序号，变化时不与上一次采样差分';
COMMENT ON COLUMN r86s_if_counter.rx_bytes IS '累计接收字节数';
COMMENT ON COLUMN r86s_if_counter.tx_bytes IS '累计发送字节数';

COMMENT ON TABLE r86s_flow IS '设备流量，按批次和五分钟窗口汇总，同一窗口可能分布在两个批次的行中';
COMMENT ON COLUMN r86s_flow.host_id IS '采集主机标识';
COMMENT ON COLUMN r86s_flow.window_ms IS 'UTC 五分钟窗口起点，Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_flow.scope IS 'internet 为互联网流量，internal 为内网互访';
COMMENT ON COLUMN r86s_flow.region IS '目标地区，取 cn、foreign、unknown，内网互访为 internal';
COMMENT ON COLUMN r86s_flow.route IS '分流结果，取 direct、proxy、unknown，proxy 经由 AWS';
COMMENT ON COLUMN r86s_flow.client_ip IS '客户端 IP';
COMMENT ON COLUMN r86s_flow.client_mac IS '客户端 MAC，未知时为 NULL，此时以 client_ip 识别设备';
COMMENT ON COLUMN r86s_flow.client_hostname IS '客户端主机名，仅用于显示';
COMMENT ON COLUMN r86s_flow.target_ip IS '目标 IP，NULL 表示同一客户端、地区和分流下合并的零散小流量';
COMMENT ON COLUMN r86s_flow.target_port IS '目标端口';
COMMENT ON COLUMN r86s_flow.protocol IS '传输协议，例如 tcp、udp';
COMMENT ON COLUMN r86s_flow.target_name IS '目标域名，未识别时为 NULL';
COMMENT ON COLUMN r86s_flow.target_name_source IS '目标域名的来源，取 xray、dns、ptr、tunnel';
COMMENT ON COLUMN r86s_flow.rx_bytes IS '客户端接收的字节数';
COMMENT ON COLUMN r86s_flow.tx_bytes IS '客户端发送的字节数';

COMMENT ON TABLE r86s_log_event IS 'R86S 归档日志，不含 DNS 查询明细和 ttyd 保活日志，这些原文只留在 AWS 归档';
COMMENT ON COLUMN r86s_log_event.host_id IS '采集主机标识，与 event_id 组成主键';
COMMENT ON COLUMN r86s_log_event.event_id IS '采集器生成的日志标识，用于去重和查询单条日志';
COMMENT ON COLUMN r86s_log_event.observed_ms IS '采集器读取到该日志的时间，UTC Unix 时间戳，单位毫秒';
COMMENT ON COLUMN r86s_log_event.category IS '采集器划分的日志类别，例如 kernel、network、dns-dhcp';
COMMENT ON COLUMN r86s_log_event.event_type IS '导入程序识别的事件类型，例如 oom、pppoe_down，普通日志归为 other';
COMMENT ON COLUMN r86s_log_event.severity IS '日志严重级别，例如 info、warn、err，无法识别时为 unknown';
COMMENT ON COLUMN r86s_log_event.log_source IS '采集器记录的日志来源标识';
COMMENT ON COLUMN r86s_log_event.preview IS '日志原文或启动快照的预览，最多 512 字符';
COMMENT ON COLUMN r86s_log_event.record_json IS '归档中的完整日志 JSON，包含原文或启动快照以及采集元数据';
