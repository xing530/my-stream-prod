package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.http.client.methods.*;
import org.apache.http.entity.*;
import org.apache.http.impl.client.*;
import org.apache.http.util.EntityUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;

/**
 * 用户画像分析主程序 - JDK 1.8 兼容版
 */
public class UserProfileMain {

    private static final String KAFKA_TOPIC = "realtime_v3_logs";
    private static final String BOOTSTRAP_SERVERS = "172.19.2.151:9092";
    private static final String CONSUMER_GROUP = "flink-user-profile";

    // Elasticsearch 配置
    private static final String ES_HOST = "localhost";
    private static final int ES_PORT = 9200;
    private static final String ES_INDEX_PREFIX = "user_profile_report";

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        EnvironmentSettingUtils.defaultParameter(env);

        // Kafka 数据源
        DataStreamSource<String> kafkaSource = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(
                        BOOTSTRAP_SERVERS,
                        KAFKA_TOPIC,
                        CONSUMER_GROUP,
                        OffsetsInitializer.earliest()
                ),
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        // 打印原始数据
        kafkaSource
                .map(jsonStr -> {
                    System.out.println("🔍 原始Kafka数据: " + jsonStr);
                    return jsonStr;
                })
                .name("原始数据打印");

        // JSON -> UserPathEvent
        DataStream<UserPathEvent> userPathStream = kafkaSource
                .map(jsonStr -> {
                    try {
                        System.out.println("📥 收到原始数据: " + jsonStr);
                        UserPathEvent event = UserPathEvent.fromJson(jsonStr);
                        if (event != null && event.isValid()) {
                            System.out.println("✅ 解析成功 - 用户: " + event.getUserId() +
                                    ", 事件: " + event.getEventType() +
                                    ", 时间戳: " + event.getTs());
                            return event;
                        } else {
                            System.err.println("❌ 无效的事件数据: " + jsonStr);
                            return null;
                        }
                    } catch (Exception e) {
                        System.err.println("❌ 解析事件数据失败: " + jsonStr + ", 错误: " + e.getMessage());
                        e.printStackTrace();
                        return null;
                    }
                })
                .filter(event -> event != null)
                .name("用户路径数据解析");

        // 用户画像分析
        DataStream<UserProfile> userProfileStream = userPathStream
                .keyBy(UserPathEvent::getUserId)
                .process(new UserProfileAnalysisTask())
                .name("用户画像分析");

        // 控制台输出
        userProfileStream
                .map(profile -> {
                    System.out.println(profile.getDetailedReport());
                    return profile;
                })
                .name("控制台输出");

        // 写入 ES（JDK 1.8 版）
        userProfileStream
                .map(profile -> {
                    JSONObject json = profile.toESJson();
                    String jsonStr = json.toJSONString();
                    String userId = profile.getUserId();
                    System.out.println("📊 准备写入ES的用户画像: " + jsonStr);
                    writeToESViaHttp(jsonStr, userId);
                    return jsonStr;
                })
                .addSink(new org.apache.flink.streaming.api.functions.sink.SinkFunction<String>() {
                    @Override
                    public void invoke(String value, Context context) {
                        System.out.println("💾 数据处理完成");
                    }
                })
                .name("ES HTTP Sink");

        System.out.println("🚀 启动用户画像分析任务...");
        env.execute("用户画像分析报表任务");
    }

    /**
     * 使用 Apache HttpClient 4.x 写入 ES（JDK 1.8 兼容）
     */
    private static void writeToESViaHttp(String jsonStr, String userId) {
        CloseableHttpClient client = HttpClients.createDefault();
        try {
            String indexName = ES_INDEX_PREFIX + "_" +
                    LocalDate.now().getYear() + "_" +
                    String.format("%02d", LocalDate.now().getMonthValue());

            String esUrl = "http://" + ES_HOST + ":" + ES_PORT +
                    "/" + indexName + "/_doc/" + userId;

            System.out.println("🌐 尝试写入ES: " + esUrl);

            HttpPut request = new HttpPut(esUrl);
            request.setHeader("Content-Type", "application/json");
            request.setEntity(new StringEntity(jsonStr, StandardCharsets.UTF_8));

            CloseableHttpResponse response = client.execute(request);
            try {
                int code = response.getStatusLine().getStatusCode();
                String body = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
                if (code >= 200 && code < 300) {
                    System.out.println("✅ HTTP写入ES成功 - 用户: " + userId + ", 索引: " + indexName);
                } else {
                    System.err.println("❌ HTTP写入ES失败 - 状态码: " + code +
                            ", 响应: " + body + ", 用户: " + userId);
                }
            } finally {
                response.close();
            }
        } catch (IOException e) {
            System.err.println("❌ HTTP写入ES异常 - 用户: " + userId + ", 错误: " + e.getMessage());
        } finally {
            try { client.close(); } catch (IOException ignored) {}
        }
    }
}