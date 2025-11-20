package com.stream.realtime.lululemon;

import com.stream.core.EnvironmentSettingUtils;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.time.ZoneId;

public class  flinksql_to_doris{

    @SneakyThrows
    public static void main(String[] args) {
        System.setProperty("HADOOP_USER_NAME", "root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000);

        EnvironmentSettingUtils.defaultParameter(env);
        env.setStateBackend(new org.apache.flink.runtime.state.hashmap.HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(
                new org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage());

        StreamTableEnvironment tenv = StreamTableEnvironment.create(env);
        env.setParallelism(1);
        tenv.getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));

        // 1. 创建 Kafka 源表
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


        String dorisSinkDDL = "CREATE TABLE IF NOT EXISTS doris_order_analysis (\n" +
                "    order_date STRING,\n" +
                "    window_start TIMESTAMP(3),\n" +
                "    window_end TIMESTAMP(3),\n" +
                "    gmv DECIMAL(18,2),\n" +
                "    top5_ids STRING,\n" +
                "    top5_product_ids STRING\n" +
                ") WITH (\n" +
                "    'connector' = 'doris',\n" +
                "    'fenodes' = '172.19.2.151:8030',\n" +  // 修改为你的 Doris FE 地址
                "    'table.identifier' = 'realtime_analysis.order_analysis_detail',\n" +
                "    'username' = 'root',\n" +  // 修改为你的用户名
                "    'password' = '',\n" +  // 修改为你的密码
                "    'sink.properties.format' = 'json',\n" +
                "    'sink.properties.read_json_by_line' = 'true',\n" +
                "    'sink.buffer-count' = '4',\n" +
                "    'sink.buffer-size' = '4086',\n" +
                "    'sink.enable-2pc' = 'false',\n" +
                "    'sink.max-retries' = '3'\n" +
                ")";

        tenv.executeSql(dorisSinkDDL);

        String datetime = "2025-10-29";
        String insertSQL = "INSERT INTO doris_order_analysis\n" +
                "WITH window_gmv AS (\n" +
                "    SELECT \n" +
                "        window_start,\n" +
                "        window_end,\n" +
                "        SUM(CASE \n" +
                "            WHEN TRY_CAST(total_amount AS DECIMAL(18,2)) IS NOT NULL THEN CAST(total_amount AS DECIMAL(18,2))\n" +
                "            ELSE CAST(0 AS DECIMAL(18,2))\n" +
                "        END) as total_gmv\n" +
                "    FROM TABLE(\n" +
                "        CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
                "    )\n" +
                "    WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '" + datetime + "'\n" +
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
                "                    WHEN TRY_CAST(total_amount AS DECIMAL(18,2)) IS NOT NULL THEN CAST(total_amount AS DECIMAL(18,2))\n" +
                "                    ELSE CAST(0 AS DECIMAL(18,2))\n" +
                "                END) DESC\n" +
                "            ) as rn\n" +
                "        FROM TABLE(\n" +
                "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
                "        )\n" +
                "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '" + datetime + "'\n" +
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
                "                    WHEN TRY_CAST(total_amount AS DECIMAL(18,2)) IS NOT NULL THEN CAST(total_amount AS DECIMAL(18,2))\n" +
                "                    ELSE CAST(0 AS DECIMAL(18,2))\n" +
                "                END) DESC\n" +
                "            ) as rn\n" +
                "        FROM TABLE(\n" +
                "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
                "        )\n" +
                "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '" + datetime + "'\n" +
                "        GROUP BY window_start, window_end, product_id\n" +
                "    )\n" +
                "    WHERE rn <= 5\n" +
                "    GROUP BY window_start, window_end\n" +
                ")\n" +
                "SELECT \n" +
                "    DATE_FORMAT(wg.window_start, 'yyyy-MM-dd') as order_date, \n" +
                "    wg.window_start, \n" +
                "    wg.window_end, \n" +
                "    wg.total_gmv as gmv,\n" +
                "    COALESCE(ti.top5_ids, '') as top5_ids,\n" +
                "    COALESCE(tp.top5_product_ids, '') as top5_product_ids\n" +
                "FROM window_gmv wg\n" +
                "LEFT JOIN top_ids ti ON wg.window_start = ti.window_start AND wg.window_end = ti.window_end\n" +
                "LEFT JOIN top_products tp ON wg.window_start = tp.window_start AND wg.window_end = tp.window_end";

        System.out.println("=== 开始写入 Doris 数据库 ===");

        // 使用 TableResult 执行并等待
        TableResult result = tenv.executeSql(insertSQL);

        // 等待作业完成
        result.await();

        System.out.println("作业执行完成！");
    }
}


//package com.stream.realtime.lululemon;
//
//import com.stream.core.EnvironmentSettingUtils;
//import lombok.SneakyThrows;
//import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
//import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
//
//import java.time.ZoneId;
//
//public class flinksql_to_doris {
//    @SneakyThrows
//    public static void main(String[] args) {
//
//        System.setProperty("HADOOP_USER_NAME", "root");
//        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//        env.enableCheckpointing(60000);
//
//        EnvironmentSettingUtils.defaultParameter(env);
//        env.setStateBackend(new org.apache.flink.runtime.state.hashmap.HashMapStateBackend());
//        env.getCheckpointConfig().setCheckpointStorage(
//                new org.apache.flink.runtime.state.storage.JobManagerCheckpointStorage());
//
//        StreamTableEnvironment tenv = StreamTableEnvironment.create(env);
//        env.setParallelism(1);
//        tenv.getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
//
//        // Kafka源表
//        String source_kafka_order_info_ddl = "create table if not exists t_kafka_oms_order_info (\n" +
//                "    id string,\n" +
//                "    order_id string,\n" +
//                "    user_id string,\n" +
//                "    user_name string,\n" +
//                "    phone_number string,\n" +
//                "    product_link string,\n" +
//                "    product_id string,\n" +
//                "    color string,\n" +
//                "    size string,\n" +
//                "    item_id string,\n" +
//                "    material string,\n" +
//                "    sale_num string,\n" +
//                "    sale_amount string,\n" +
//                "    total_amount string,\n" +
//                "    product_name string,\n" +
//                "    is_online_sales string,\n" +
//                "    shipping_address string,\n" +
//                "    recommendations_product_ids string,\n" +
//                "    ds string,\n" +
//                "    ts bigint,\n" +
//                "    ts_ms as case when ts < 100000000000 then to_timestamp_ltz(ts * 1000, 3) else to_timestamp_ltz(ts, 3) end,\n" +
//                "    insert_time string,\n" +
//                "    table_name string,\n" +
//                "    op string,\n" +
//                "    watermark for ts_ms as ts_ms - interval '5' second\n" +
//                ")\n" +
//                "with (\n" +
//                "    'connector' = 'kafka',\n" +
//                "    'topic' = 'realtime_v3_order_info',\n" +
//                "    'properties.bootstrap.servers'= '172.19.2.151:9092',\n" +
//                "    'properties.group.id' = 'order-analysis1',\n" +
//                "    'scan.startup.mode' = 'earliest-offset',\n" +
//                "    'format' = 'json',\n" +
//                "    'json.fail-on-missing-field' = 'false',\n" +
//                "    'json.ignore-parse-errors' = 'true'\n" +
//                ")";
//
//        tenv.executeSql(source_kafka_order_info_ddl);
//
//        // 创建Doris Sink表
//        String dorisSinkTable = "CREATE TABLE IF NOT EXISTS order_analysis_sink (\n" +
//                "    order_date STRING,\n" +
//                "    window_start STRING,\n" +
//                "    window_end STRING,\n" +
//                "    gmv DECIMAL(18,2),\n" +
//                "    top5_ids STRING,\n" +
//                "    top5_product_ids STRING\n" +
//                ") WITH (\n" +
//                "    'connector' = 'doris',\n" +
//                "    'fenodes' = '172.19.2.151:8030',\n" +
//                "    'table.identifier' = 'realtime_analysis.order_analysis_detail',\n" +
//                "    'username' = 'root',\n" +
//                "    'password' = '',\n" +
//                "    'sink.buffer-flush.max-rows' = '1000',\n" +
//                "    'sink.buffer-flush.interval' = '5000',\n" +
//                "    'sink.max-retries' = '3',\n" +
//                "    'sink.properties.format' = 'json',\n" +
//                "    'sink.properties.read_json_by_line' = 'true'\n" +
//                ")";
//
//        tenv.executeSql(dorisSinkTable);
//
//        // 先预览数据
//        tenv.executeSql(
//                "CREATE TEMPORARY VIEW order_analysis_view AS \n" +
//                        "WITH window_gmv AS (\n" +
//                        "    SELECT \n" +
//                        "        window_start,\n" +
//                        "        window_end,\n" +
//                        "        SUM(CASE \n" +
//                        "            WHEN REGEXP(total_amount, '^[-]?[0-9]*\\.?[0-9]+$') THEN CAST(total_amount AS DECIMAL(18,2))\n" +
//                        "            ELSE CAST(0 AS DECIMAL(18,2))\n" +
//                        "        END) as total_gmv\n" +
//                        "    FROM TABLE(\n" +
//                        "        CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
//                        "    )\n" +
//                        "    WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '2025-10-29'\n" +
//                        "    GROUP BY window_start, window_end\n" +
//                        "),\n" +
//                        "top_ids AS (\n" +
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
//                        "                ORDER BY SUM(CASE \n" +
//                        "                    WHEN REGEXP(total_amount, '^[-]?[0-9]*\\.?[0-9]+$') THEN CAST(total_amount AS DECIMAL(18,2))\n" +
//                        "                    ELSE CAST(0 AS DECIMAL(18,2))\n" +
//                        "                END) DESC\n" +
//                        "            ) as rn\n" +
//                        "        FROM TABLE(\n" +
//                        "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
//                        "        )\n" +
//                        "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '2025-10-29'\n" +
//                        "        GROUP BY window_start, window_end, id\n" +
//                        "    )\n" +
//                        "    WHERE rn <= 5\n" +
//                        "    GROUP BY window_start, window_end\n" +
//                        "),\n" +
//                        "top_products AS (\n" +
//                        "    SELECT \n" +
//                        "        window_start,\n" +
//                        "        window_end,\n" +
//                        "        LISTAGG(product_id, ',') as top5_product_ids\n" +
//                        "    FROM (\n" +
//                        "        SELECT \n" +
//                        "            window_start,\n" +
//                        "            window_end,\n" +
//                        "            product_id,\n" +
//                        "            ROW_NUMBER() OVER (\n" +
//                        "                PARTITION BY window_start, window_end \n" +
//                        "                ORDER BY SUM(CASE \n" +
//                        "                    WHEN REGEXP(total_amount, '^[-]?[0-9]*\\.?[0-9]+$') THEN CAST(total_amount AS DECIMAL(18,2))\n" +
//                        "                    ELSE CAST(0 AS DECIMAL(18,2))\n" +
//                        "                END) DESC\n" +
//                        "            ) as rn\n" +
//                        "        FROM TABLE(\n" +
//                        "            CUMULATE(TABLE t_kafka_oms_order_info, DESCRIPTOR(ts_ms), INTERVAL '10' MINUTES, INTERVAL '1' DAY)\n" +
//                        "        )\n" +
//                        "        WHERE DATE_FORMAT(ts_ms, 'yyyy-MM-dd') = '2025-10-29'\n" +
//                        "        GROUP BY window_start, window_end, product_id\n" +
//                        "    )\n" +
//                        "    WHERE rn <= 5\n" +
//                        "    GROUP BY window_start, window_end\n" +
//                        ")\n" +
//                        "SELECT \n" +
//                        "    DATE_FORMAT(wg.window_start, 'yyyy-MM-dd') as order_date, \n" +
//                        "    DATE_FORMAT(wg.window_start, 'yyyy-MM-dd HH:mm:ss') as window_start, \n" +
//                        "    DATE_FORMAT(wg.window_end, 'yyyy-MM-dd HH:mm:ss') as window_end, \n" +
//                        "    wg.total_gmv as gmv,\n" +
//                        "    COALESCE(ti.top5_ids, '') as top5_ids,\n" +
//                        "    COALESCE(tp.top5_product_ids, '') as top5_product_ids\n" +
//                        "FROM window_gmv wg\n" +
//                        "LEFT JOIN top_ids ti ON wg.window_start = ti.window_start AND wg.window_end = ti.window_end\n" +
//                        "LEFT JOIN top_products tp ON wg.window_start = tp.window_start AND wg.window_end = tp.window_end"
//        );
//
//        // 预览数据
//        System.out.println("预览查询结果：");
//        tenv.executeSql("SELECT * FROM order_analysis_view").print();
//
//        // 插入到Doris
//        System.out.println("开始插入数据到Doris...");
//        tenv.executeSql("INSERT INTO order_analysis_sink SELECT * FROM order_analysis_view");
//
////        System.out.println("数据插入Doris完成！");
//
//        env.execute("Kafka to Doris Analysis Job");
//    }
//}