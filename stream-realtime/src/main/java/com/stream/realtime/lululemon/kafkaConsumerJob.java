package com.stream.realtime.lululemon;//package com.stream.realtime.lululemon;//package com.stream.realtime.lululemon;//package com.stream.realtime.lululemon;
////
////import lombok.SneakyThrows;
////import org.apache.flink.api.common.restartstrategy.RestartStrategies;
////import org.apache.flink.api.common.time.Time;
////import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
////import org.apache.flink.streaming.api.CheckpointingMode;
////import org.apache.flink.streaming.api.environment.CheckpointConfig;
////import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
////import org.apache.flink.table.api.Table;
////import org.apache.flink.table.api.TableResult;
////import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
////import org.slf4j.Logger;
////import org.slf4j.LoggerFactory;
////
////import java.util.concurrent.TimeUnit;
////
////public class kafkaConsumerJob {
////    private static final Logger logger = LoggerFactory.getLogger(kafkaConsumerJob.class);
////    private static final String KAFKA_BROKERS = "172.19.2.151:9092";
////    private static final String KAFKA_TOPIC = "realtime_v3_order_info";
////
////    @SneakyThrows
////    public static void main(String[] args) {
////        System.setProperty("HADOOP_USER_NAME","root");
////        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
////
////        env.setStateBackend(new HashMapStateBackend());
////        env.enableCheckpointing(60000);
////        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
////        checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
////        checkpointConfig.setCheckpointTimeout(60000);
////        checkpointConfig.setMinPauseBetweenCheckpoints(2000);
////        checkpointConfig.enableExternalizedCheckpoints(
////                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
////        );
////        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
////                3, //尝试重启次数
////                Time.of(10, TimeUnit.SECONDS) //每次重启间隔
////        ));
////
////        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
////
////        tEnv.getConfig().getConfiguration().setString("table.local-time-zone","Asia/Shanghai");
////        tEnv.getConfig().getConfiguration().setString("table.exec.source.idle-timeout","30 s");
////
////        // 创建Kafka表
////        tEnv.executeSql(
////                "CREATE TABLE oms_order_dtl_kafka (\n" +
////                        "  id BIGINT,\n" +
////                        "  order_id STRING,\n" +
////                        "  user_id STRING,\n" +
////                        "  user_name STRING,\n" +
////                        "  phone_number STRING,\n" +
////                        "  product_link STRING,\n" +
////                        "  product_id STRING,\n" +
////                        "  color STRING,\n" +
////                        "  size STRING,\n" +
////                        "  item_id STRING,\n" +
////                        "  material STRING,\n" +
////                        "  sale_num INT,\n" +
////                        "  sale_amount DECIMAL(18,2),\n" +
////                        "  total_amount DECIMAL(18,2),\n" +
////                        "  product_name STRING,\n" +
////                        "  is_online_sales BOOLEAN,\n" +
////                        "  shipping_address STRING,\n" +
////                        "  recommendations_product_ids STRING,\n" +
////                        "  ds STRING,\n" +
////                        "  ts BIGINT,\n" +
////                        "  insert_time BIGINT,\n" +
////                        "  table_name STRING,\n" +
////                        "  op STRING,\n" +
////                        "  ts_ms AS TO_TIMESTAMP_LTZ(ts * 1000, 3),\n" +
////                        "  WATERMARK FOR ts_ms AS ts_ms - INTERVAL '5' SECOND\n" +
////                        ")\n" +
////                        "WITH (\n" +
////                        "  'connector' = 'kafka',\n" +
////                        "  'topic' = 'realtime_v3_order_info',\n" +
////                        "  'properties.bootstrap.servers' = '172.19.2.151:9092',\n" +
////                        "  'properties.group.id' = 'order-analysis1',\n" +
////                        "  'scan.startup.mode' = 'earliest-offset',\n" +
////                        "  'format' = 'json',\n" +
////                        "  'json.ignore-parse-errors' = 'true'\n" +
////                        ")"
////        );
////
////
////        String cumulativeQuery =
////                "WITH cumulative_windows AS (\n" +
////                        "  SELECT\n" +
////                        "    window_start,\n" +
////                        "    window_end,\n" +
////                        "    COUNT(*) AS order_count,\n" +
////                        "    SUM(total_amount) AS total_amount_sum\n" +
////                        "  FROM TABLE(\n" +
////                        "    CUMULATE(TABLE oms_order_dtl_kafka, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTE, INTERVAL '1' HOUR)\n" +
////                        "  )\n" +
////                        "  WHERE ds BETWEEN '2025-10-28 00:00:00' AND '2025-10-28 23:59:59'\n" +
////                        "    AND op IN ('r', '+I', '+U')\n" +
////                        "  GROUP BY window_start, window_end\n" +
////                        ")\n" +
////                        "SELECT\n" +
////                        "  window_start,\n" +
////                        "  window_end,\n" +
////                        "  SUM(order_count) OVER (ORDER BY window_end ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS order_count_cumulative,\n" +
////                        "  SUM(total_amount_sum) OVER (ORDER BY window_end ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total_amount_sum_cumulative\n" +
////                        "FROM cumulative_windows\n" +
////                        "ORDER BY window_end";
////
////        tEnv.executeSql(cumulativeQuery).print();
////
////
////
////    }
////}
////
//
//
//
//
//
//
////package com.stream.realtime.lululemon;
////
////import com.stream.core.EnvironmentSettingUtils;
////import lombok.SneakyThrows;
////import org.apache.flink.api.common.restartstrategy.RestartStrategies;
////import org.apache.flink.api.common.time.Time;
////import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
////import org.apache.flink.streaming.api.CheckpointingMode;
////import org.apache.flink.streaming.api.environment.CheckpointConfig;
////import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
////import org.apache.flink.table.api.TableResult;
////import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
////
////import java.time.ZoneId;
////import java.util.concurrent.TimeUnit;
////
////public class kafkaConsumerJob {
////
////    @SneakyThrows
////    public static void main(String[] args) {
////        System.setProperty("HADOOP_USER_NAME","root");
////
////        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
////
////        // State backend
////        env.setStateBackend(new HashMapStateBackend());
////        env.enableCheckpointing(60000);
////        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
////        checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
////        checkpointConfig.setCheckpointTimeout(60000);
////        checkpointConfig.setMinPauseBetweenCheckpoints(2000);
////        checkpointConfig.enableExternalizedCheckpoints(
////                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
////        );
////
////        // Restart strategy
////        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
////                3,
////                Time.of(10, TimeUnit.SECONDS)
////        ));
////
////        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
////        tEnv.getConfig().getConfiguration().setString("table.local-time-zone","Asia/Shanghai");
////        tEnv.getConfig().getConfiguration().setString("table.exec.source.idle-timeout","30 s");
////
////        // Kafka source table
////        tEnv.executeSql(
////                "CREATE TABLE oms_order_dtl_kafka (\n" +
////                        "  id BIGINT,\n" +
////                        "  order_id STRING,\n" +
////                        "  user_id STRING,\n" +
////                        "  user_name STRING,\n" +
////                        "  phone_number STRING,\n" +
////                        "  product_link STRING,\n" +
////                        "  product_id STRING,\n" +
////                        "  color STRING,\n" +
////                        "  size STRING,\n" +
////                        "  item_id STRING,\n" +
////                        "  material STRING,\n" +
////                        "  sale_num INT,\n" +
////                        "  sale_amount DECIMAL(18,2),\n" +
////                        "  total_amount DECIMAL(18,2),\n" +
////                        "  product_name STRING,\n" +
////                        "  is_online_sales BOOLEAN,\n" +
////                        "  shipping_address STRING,\n" +
////                        "  recommendations_product_ids STRING,\n" +
////                        "  ds STRING,\n" +
////                        "  ts BIGINT,\n" +
////                        "  insert_time BIGINT,\n" +
////                        "  table_name STRING,\n" +
////                        "  op STRING,\n" +
////                        "  ts_ms AS TO_TIMESTAMP_LTZ(ts * 1000, 3),\n" +
////                        "  WATERMARK FOR ts_ms AS ts_ms - INTERVAL '5' SECOND\n" +
////                        ") WITH (\n" +
////                        "  'connector' = 'kafka',\n" +
////                        "  'topic' = 'realtime_v3_order_info',\n" +
////                        "  'properties.bootstrap.servers' = '172.19.2.151:9092',\n" +
////                        "  'properties.group.id' = 'order-analysis1',\n" +
////                        "  'scan.startup.mode' = 'earliest-offset',\n" +
////                        "  'format' = 'json',\n" +
////                        "  'json.ignore-parse-errors' = 'true'\n" +
////                        ")"
////        );
////
////        // 累计窗口查询
////
////        tEnv.executeSql(
////                "SELECT\n" +
////                        "  window_start,\n" +
////                        "  window_end,\n" +
////                        "  COUNT(*) AS order_count,\n" +
////                        "  SUM(total_amount) AS total_amount_sum\n" +
////                        "FROM TABLE(\n" +
////                        "  CUMULATE(\n" +
////                        "    TABLE oms_order_dtl_kafka, \n" +
////                        "    DESCRIPTOR(ts_ms), \n" +
////                        "    INTERVAL '10' MINUTE,\n" +
////                        "    INTERVAL '1' HOUR\n" +
////                        "  )\n" +
////                        ")\n" +
////                        "WHERE ds >= '2025-10-28 00:00:00' AND ds <= '2025-10-28 23:59:59'\n" +
////                        "  AND op IN ('r', '+I', '+U')\n" +
////                        "GROUP BY window_start, window_end"
////        ).print();
////
////    }
////}
//
//


import com.stream.core.EnvironmentSettingUtils;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;


import java.time.ZoneId;


public class kafkaConsumerJob {

    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000);

        EnvironmentSettingUtils.defaultParameter(env);
        env.setStateBackend(new org.apache.flink.runtime.state.hashmap.HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                new org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage());

//        // 然后覆盖 RocksDB 配置
//        env.setStateBackend(new org.apache.flink.runtime.state.hashmap.HashMapStateBackend());
//        env.getCheckpointConfig().setCheckpointStorage(
//                new org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage());


        StreamTableEnvironment tenv = StreamTableEnvironment.create(env);
        env.setParallelism(1);
        tenv.getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));

        String source_kafka_order_info_ddl = "create table if not exists t_kafka_oms_order_info (\n" +
                "    id string,\n" +
                "    order_id string,\n" +
                "    user_id string,\n" +
                "    user_name string,\n" +
                "    phone_number string,\n" +
                "    product_link string,\n" +
                "    product_id string,\n" +
                "    color string,\n" +
                "    size string,\n" +
                "    item_id string,\n" +
                "    material string,\n" +
                "    sale_num string,\n" +
                "    sale_amount string,\n" +
                "    total_amount string,\n" +
                "    product_name string,\n" +
                "    is_online_sales string,\n" +
                "    shipping_address string,\n" +
                "    recommendations_product_ids string,\n" +
                "    ds string,\n" +
                "    ts bigint,\n" +
                "    ts_ms as case when ts < 100000000000 then to_timestamp_ltz(ts * 1000, 3) else to_timestamp_ltz(ts, 3) end,\n" +
                "    insert_time string,\n" +
                "    table_name string,\n" +
                "    op string,\n" +
                "    watermark for ts_ms as ts_ms - interval '5' second\n" +
                ")\n" +
                "with (\n" +
                "    'connector' = 'kafka',\n" +
                "    'topic' = 'realtime_v3_order_info',\n" +
                "    'properties.bootstrap.servers'= '172.19.2.151:9092',\n" +
                "    'properties.group.id' = 'order-analysis1',\n" +
                "    'scan.startup.mode' = 'earliest-offset',\n" +
                "    'format' = 'json',\n" +
                "    'json.fail-on-missing-field' = 'false',\n" +
                "    'json.ignore-parse-errors' = 'true'\n" +
                ")";

        tenv.executeSql(source_kafka_order_info_ddl);
//
//        tenv.executeSql(
//                "SELECT DATE_FORMAT(window_start, 'yyyy-MM-dd') as order_date, \n" +
//                        "    window_start, \n" +
//                        "    window_end, \n" +
//                        "    SUM(CAST(total_amount AS DECIMAL(18,2))) as GMV\n" +
//                        "FROM TABLE(\n" +
//                        "    CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES,INTERVAL '1' DAY)\n" +
//                        ")\n" +
//                        "WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '2025-10-28'\n" +
//                        "GROUP BY window_start, window_end"
//        ).print();




//        tenv.executeSql(
//                "WITH window_gmv AS (\n" +
//                        "    SELECT \n" +
//                        "        window_start,\n" +
//                        "        window_end,\n" +
//                        "        SUM(CAST(total_amount AS DECIMAL(18,2))) as total_gmv\n" +
//                        "    FROM TABLE(\n" +
//                        "        CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
//                        "    )\n" +
//                        "    WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '2025-10-28'\n" +
//                        "    GROUP BY window_start, window_end\n" +
//                        "),\n" +
//                        "top_products AS (\n" +
//                        "    SELECT \n" +
//                        "        window_start,\n" +
//                        "        window_end,\n" +
//                        "        LISTAGG(id, ',') as top5_ids\n" +
//                        "    FROM (\n" +
//                        "        SELECT \n" +
//                        "            window_start,\n" +
//                        "            window_end,\n" +
//                        "            id,\n" +
//                        "            ROW_NUMBER() OVER (\n" +
//                        "                PARTITION BY window_start, window_end \n" +
//                        "                ORDER BY SUM(CAST(total_amount AS DECIMAL(18,2))) DESC\n" +
//                        "            ) as rn\n" +
//                        "        FROM TABLE(\n" +
//                        "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
//                        "        )\n" +
//                        "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '2025-10-28'\n" +
//                        "        GROUP BY window_start, window_end, id\n" +
//                        "    )\n" +
//                        "    WHERE rn <= 5\n" +
//                        "    GROUP BY window_start, window_end\n" +
//                        ")\n" +
//                        "SELECT \n" +
//                        "    DATE_FORMAT(wg.window_start, 'yyyy-MM-dd') as order_date, \n" +
//                        "    wg.window_start, \n" +
//                        "    wg.window_end, \n" +
//                        "    wg.total_gmv as GMV,\n" +
//                        "    COALESCE(tp.top5_ids, '') as top5_ids\n" +
//                        "FROM window_gmv wg\n" +
//                        "LEFT JOIN top_products tp ON wg.window_start = tp.window_start AND wg.window_end = tp.window_end"
//        ).print();



        // 定义日期变量
        String targetDate = "2025-10-27";

        tenv.executeSql(
                "WITH window_gmv AS (\n" +
                        "    SELECT \n" +
                        "        window_start,\n" +
                        "        window_end,\n" +
                        "        SUM(CASE \n" +
                        "            WHEN REGEXP(total_amount, '^[-]?[0-9]*\\.?[0-9]+$') THEN CAST(total_amount AS DECIMAL(18,2))\n" +
                        "            ELSE CAST(0 AS DECIMAL(18,2))\n" +
                        "        END) as total_gmv\n" +
                        "    FROM TABLE(\n" +
                        "        CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
                        "    )\n" +
                        "    WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '" + targetDate + "'\n" +
                        "    GROUP BY window_start, window_end\n" +
                        "),\n" +
                        "top_ids AS (\n" +
                        "    SELECT \n" +
                        "        window_start,\n" +
                        "        window_end,\n" +
                        "        LISTAGG(id, ',') as top5_ids\n" +
                        "    FROM (\n" +
                        "        SELECT \n" +
                        "            window_start,\n" +
                        "            window_end,\n" +
                        "            id,\n" +
                        "            ROW_NUMBER() OVER (\n" +
                        "                PARTITION BY window_start, window_end \n" +
                        "                ORDER BY SUM(CASE \n" +
                        "                    WHEN REGEXP(total_amount, '^[-]?[0-9]*\\.?[0-9]+$') THEN CAST(total_amount AS DECIMAL(18,2))\n" +
                        "                    ELSE CAST(0 AS DECIMAL(18,2))\n" +
                        "                END) DESC\n" +
                        "            ) as rn\n" +
                        "        FROM TABLE(\n" +
                        "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
                        "        )\n" +
                        "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '" + targetDate + "'\n" +
                        "        GROUP BY window_start, window_end, id\n" +
                        "    )\n" +
                        "    WHERE rn <= 5\n" +
                        "    GROUP BY window_start, window_end\n" +
                        "),\n" +
                        "top_products AS (\n" +
                        "    SELECT \n" +
                        "        window_start,\n" +
                        "        window_end,\n" +
                        "        LISTAGG(product_id, ',') as top5_product_ids\n" +
                        "    FROM (\n" +
                        "        SELECT \n" +
                        "            window_start,\n" +
                        "            window_end,\n" +
                        "            product_id,\n" +
                        "            ROW_NUMBER() OVER (\n" +
                        "                PARTITION BY window_start, window_end \n" +
                        "                ORDER BY SUM(CASE \n" +
                        "                    WHEN REGEXP(total_amount, '^[-]?[0-9]*\\.?[0-9]+$') THEN CAST(total_amount AS DECIMAL(18,2))\n" +
                        "                    ELSE CAST(0 AS DECIMAL(18,2))\n" +
                        "                END) DESC\n" +
                        "            ) as rn\n" +
                        "        FROM TABLE(\n" +
                        "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
                        "        )\n" +
                        "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '" + targetDate + "'\n" +
                        "        GROUP BY window_start, window_end, product_id\n" +
                        "    )\n" +
                        "    WHERE rn <= 5\n" +
                        "    GROUP BY window_start, window_end\n" +
                        ")\n" +
                        "SELECT \n" +
                        "    DATE_FORMAT(wg.window_start, 'yyyy-MM-dd') as order_date, \n" +
                        "    wg.window_start, \n" +
                        "    wg.window_end, \n" +
                        "    wg.total_gmv as GMV,\n" +
                        "    COALESCE(ti.top5_ids, '') as top5_ids,\n" +
                        "    COALESCE(tp.top5_product_ids, '') as top5_product_ids\n" +
                        "FROM window_gmv wg\n" +
                        "LEFT JOIN top_ids ti ON wg.window_start = ti.window_start AND wg.window_end = ti.window_end\n" +
                        "LEFT JOIN top_products tp ON wg.window_start = tp.window_start AND wg.window_end = tp.window_end"
        ).print();


        env.execute();

    }

}



