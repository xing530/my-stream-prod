package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.util.Collector;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.stream.Collectors;
import java.util.Properties;

public class Label_sqlserver_dtl_comment_to_kafka {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        EnvironmentSettingUtils.defaultParameter(env);

        // Kafka 配置
        String kafkaBootstrap = "172.19.2.151:9092";
        String kafkaTopic = "realtime_v3_order_comment";
        KafkaUtils.createKafkaTopic(kafkaBootstrap, kafkaTopic, 3, (short) 1, true);

        // SQL Server CDC 源（🔧 修复 DECIMAL 被输出成 Base64 乱码）
        Properties debeziumProps = new Properties();
        debeziumProps.put("decimal.handling.mode", "string");  // ⭐关键修复金额乱码

        DebeziumSourceFunction<String> sqlServerSource =
                SqlServerSource.<String>builder()
                        .hostname("172.19.2.151")
                        .port(1433)
                        .database("realtime_v3")
                        .tableList("dbo.oms_data_order_dtl_comment")
                        .username("root")
                        .password("Hjx11266733./")
                        .debeziumProperties(debeziumProps) // ⭐正确的位置
                        .deserializer(new JsonDebeziumDeserializationSchema()) // 保持你的原样
                        .build();

        DataStreamSource<String> sourceStream = env.addSource(sqlServerSource, "SqlServer-Source");

        // 读取敏感词文件并广播
        String sensitiveWordFile = "E:\\2211a\\m2\\stream-test1\\stream-bda-prod\\data2\\suspected-sensitive-words.txt";
        List<String> sensitiveWords = Files.lines(Paths.get(sensitiveWordFile))
                .map(String::trim)
                .filter(line -> !line.isEmpty())
                .collect(Collectors.toList());

        System.out.println("✅ 已加载敏感词数量: " + sensitiveWords.size());

        MapStateDescriptor<String, Boolean> sensitiveStateDescriptor =
                new MapStateDescriptor<>("sensitiveWords", Types.STRING, Types.BOOLEAN);

        BroadcastStream<String> broadcastWords = env.fromCollection(sensitiveWords)
                .broadcast(sensitiveStateDescriptor);

        // 调试打印 CDC 原始数据
        SingleOutputStreamOperator<String> debugStream = sourceStream
                .map(json -> {
                    try {
                        JSONObject obj = JSON.parseObject(json);
                        JSONObject after = obj.getJSONObject("after");
                        if (after != null) {
                            System.out.println("=== 原始CDC数据字段分析 ===");
                            for (Map.Entry<String, Object> entry : after.entrySet()) {
                                String key = entry.getKey();
                                Object value = entry.getValue();
                                System.out.println("字段: " + key + ", 类型: " +
                                        (value != null ? value.getClass().getSimpleName() : "null") +
                                        ", 值: " + value);
                            }
                            System.out.println("==========================");
                        }
                    } catch (Exception e) {
                        System.err.println("❌ 调试输出失败: " + e.getMessage());
                    }
                    return json;
                })
                .name("debug-print");

        // 按用户ID KeyBy
        KeyedStream<String, String> keyedStream = debugStream.keyBy(json -> {
            try {
                JSONObject obj = JSON.parseObject(json);
                JSONObject after = obj.getJSONObject("after");
                return after != null ? after.getString("user_id") : "unknown";
            } catch (Exception e) {
                return "unknown";
            }
        });

        // 敏感词检测 + 全字段输出 + 金额字段解码
        SingleOutputStreamOperator<String> processedStream = keyedStream
                .connect(broadcastWords)
                .process(new SensitiveWordProcessor())
                .name("sensitive-word-processor");

        // 写入 Kafka
        KafkaSink<String> kafkaSink = KafkaUtils.buildKafkaSink(kafkaBootstrap, kafkaTopic);
        processedStream.sinkTo(kafkaSink);

        env.execute("SQLServer Comment to Kafka with Sensitive Filter");
    }

    /**
     * 敏感词处理类
     */
    public static class SensitiveWordProcessor extends KeyedBroadcastProcessFunction<String, String, String, String> {

        private MapStateDescriptor<String, Boolean> sensitiveStateDescriptor =
                new MapStateDescriptor<>("sensitiveWords", Types.STRING, Types.BOOLEAN);

        @Override
        public void processElement(String commentJson, ReadOnlyContext ctx, Collector<String> out) throws Exception {
            try {
                JSONObject obj = JSON.parseObject(commentJson);
                JSONObject after = obj.getJSONObject("after");
                if (after == null) return;

                String commentText = after.getString("comment");
                if (commentText == null) commentText = "";

                List<String> matchedWords = new ArrayList<>();
                String processedComment = commentText;

                ReadOnlyBroadcastState<String, Boolean> broadcastState = ctx.getBroadcastState(sensitiveStateDescriptor);

                // 敏感词检测和替换
                for (Map.Entry<String, Boolean> entry : broadcastState.immutableEntries()) {
                    String word = entry.getKey();
                    if (processedComment.contains(word)) {
                        matchedWords.add(word);
                        processedComment = processedComment.replace(word, "****");
                    }
                }

                // 创建结果对象，处理所有字段
                JSONObject result = new JSONObject();
                for (Map.Entry<String, Object> entry : after.entrySet()) {
                    result.put(entry.getKey(), entry.getValue());
                }

                // 添加处理后的字段
                result.put("original_comment", commentText);
                result.put("processed_comment", processedComment);
                result.put("sensitive_words", matchedWords);

                out.collect(result.toJSONString());

            } catch (Exception e) {
                System.err.println("❌ 处理数据失败: " + e.getMessage());
                System.err.println("原始数据: " + commentJson);
                e.printStackTrace();
            }
        }

        @Override
        public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
            ctx.getBroadcastState(sensitiveStateDescriptor).put(value, true);
        }
    }

    // 判断 Base64
    private static boolean isLikelyBase64(String str) {
        if (str == null || str.length() < 4) return false;
        return str.length() % 4 == 0 &&
                str.matches("^[A-Za-z0-9+/]*={0,2}$");
    }
}
