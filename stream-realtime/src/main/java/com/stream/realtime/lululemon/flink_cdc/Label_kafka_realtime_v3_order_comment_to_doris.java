//package com.stream.realtime.lululemon.flink_cdc;
//
//import com.alibaba.fastjson2.JSON;
//import com.alibaba.fastjson2.JSONObject;
//import com.alibaba.fastjson2.JSONArray;
//import com.alibaba.fastjson2.JSONWriter;
//import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
//import org.apache.flink.streaming.api.datastream.DataStream;
//import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
//import org.apache.flink.api.common.serialization.SimpleStringSchema;
//
//// ⭐ 引入你的工具类
//import com.stream.realtime.lululemon.flink_sql.page_Hot_words_national.utils.ClothingSizeConverter;
//
//import java.nio.file.Files;
//import java.nio.file.Paths;
//import java.util.*;
//import java.util.stream.Collectors;
//
//public class Label_kafka_realtime_v3_order_comment_to_doris {
//
//    public static void main(String[] args) throws Exception {
//
//        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//        env.enableCheckpointing(10000);
//
//        // 1) 加载敏感词
//        List<String> p0Words = Files.lines(Paths.get("data2/a1.txt"))
//                .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());
//
//        List<String> p1Words = Files.lines(Paths.get("data2/a2.txt"))
//                .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());
//
//        // 2) Kafka Consumer
//        Properties props = new Properties();
//        props.setProperty("bootstrap.servers", "172.19.2.151:9092");
//        props.setProperty("group.id", "flink-comment-consumer-test");
//        props.setProperty("auto.offset.reset", "earliest");
//
//        FlinkKafkaConsumer<String> kafkaConsumer =
//                new FlinkKafkaConsumer<>("realtime_v3_order_comment",
//                        new SimpleStringSchema(), props);
//        kafkaConsumer.setStartFromEarliest();
//
//        DataStream<String> sourceStream = env.addSource(kafkaConsumer);
//
//        // 3) 处理数据
//        sourceStream.map(json -> {
//            try {
//                JSONObject obj = JSON.parseObject(json);
//                JSONObject out = new JSONObject();
//
//                // 复制字段
//                out.put("id", obj.getLong("id"));
//                out.put("order_id", obj.getString("order_id"));
//                out.put("user_id", String.valueOf(obj.get("user_id")));
//                out.put("product_id", obj.getString("product_id"));
//                out.put("brand_series", obj.getString("brand_series"));
//                out.put("product", obj.getString("product"));
//                out.put("comment", obj.getString("comment"));
//
//                // ❌ 不再保留 original_comment（你要求删除）
//                // out.put("original_comment", obj.getString("original_comment"));
//
//                out.put("processed_comment", obj.getString("processed_comment"));
//
//                JSONArray sensitiveWords = obj.getJSONArray("sensitive_words");
//                if (sensitiveWords == null) sensitiveWords = new JSONArray();
//                out.put("sensitive_words", sensitiveWords);
//
//                out.put("ts", obj.getLong("ts"));
//                out.put("ds", obj.getLong("ds"));
//                out.put("created_at", obj.getLong("created_at"));
//
//                // 处理敏感词等级
//                String level = "P2";
//                String userFlag = "NORMAL";
//                boolean blocked = false;
//                int code = 0;
//
//                for (Object w : sensitiveWords) {
//                    String word = w.toString();
//                    if (p0Words.contains(word)) {
//                        level = "P0";
//                        userFlag = "BLACK_P0";
//                        blocked = true;
//                        code = 356;
//                        break;
//                    }
//                    if (p1Words.contains(word)) {
//                        level = "P1";
//                        userFlag = "BLACK_P1";
//                        blocked = true;
//                        code = 30;
//                    }
//                }
//
//                out.put("sensitive_level", level);
//                out.put("user_flag", userFlag);
//                out.put("blocked", blocked);
//                out.put("level_code", code);
//
//                // ======== ⭐ 新增字段 ========
//                String size = obj.getString("size");
//                out.put("size", size);
//                out.put("sale_num", tryParseInt(obj.get("sale_num")));
//                out.put("sale_amount", tryParseDouble(obj.get("sale_amount")));
//                out.put("total_amount", tryParseDouble(obj.get("total_amount")));
//
//                // ⭐⭐⭐ 使用你的工具类：ClothingSizeConverter ⭐⭐⭐
//                if (size != null && !size.isEmpty()) {
//
//                    ClothingSizeConverter.SizeInfo info =
//                            ClothingSizeConverter.convertSize(size);
//
//                    // 工具类返回 **int** → 不能与 null 比较
//                    // ⭐⭐ 约定：>0 才算有效值 ⭐⭐
//
//                    int h = info.getAverageHeight();
//                    int w = info.getAverageWeight();
//
//                    if (h > 0) {
//                        out.put("height_avg", h + " cm");
//                    } else {
//                        out.put("height_avg", null);
//                    }
//
//                    if (w > 0) {
//                        out.put("weight_avg", w + " kg");
//                    } else {
//                        out.put("weight_avg", null);
//                    }
//
//                } else {
//                    out.put("height_avg", null);
//                    out.put("weight_avg", null);
//                }
//                // =============================================
//
//                // 打印
//                System.out.println("============== 新数据 ==============");
//                System.out.println(JSON.toJSONString(out, JSONWriter.Feature.PrettyFormat));
//
//                return out;
//
//            } catch (Exception e) {
//                System.err.println("解析失败: " + json);
//                e.printStackTrace();
//                return null;
//            }
//        });
//
//        env.execute("Kafka Comment Sensitive Print");
//    }
//
//    private static Double tryParseDouble(Object v) {
//        if (v == null) return null;
//        try {
//            if (v instanceof Number) return ((Number) v).doubleValue();
//            String s = v.toString().replace(",", "").trim();
//            return s.isEmpty() ? null : Double.parseDouble(s);
//        } catch (Exception e) { return null; }
//    }
//
//    private static Integer tryParseInt(Object v) {
//        if (v == null) return null;
//        try {
//            if (v instanceof Number) return ((Number) v).intValue();
//            return Integer.parseInt(v.toString().trim());
//        } catch (Exception e) { return null; }
//    }
//}


package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONWriter;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;

// ⭐ 引入你的工具类
import com.stream.realtime.lululemon.flink_sql.page_Hot_words_national.utils.ClothingSizeConverter;
import com.stream.core.KafkaUtils;  // 引入 KafkaUtils

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.stream.Collectors;

public class Label_kafka_realtime_v3_order_comment_to_doris {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000);

        // 1) 加载敏感词
        List<String> p0Words = Files.lines(Paths.get("data2/a1.txt"))
                .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());

        List<String> p1Words = Files.lines(Paths.get("data2/a2.txt"))
                .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toList());

        // 2) Kafka Consumer - 使用 KafkaUtils 构建
        Properties consumerProps = KafkaUtils.getKafkaConsumerProperties(
                "172.19.2.151:9092",
                "flink-comment-consumer-test",
                "earliest"
        );

        FlinkKafkaConsumer<String> kafkaConsumer =
                new FlinkKafkaConsumer<>("realtime_v3_order_comment",
                        new SimpleStringSchema(), consumerProps);
        kafkaConsumer.setStartFromEarliest();

        DataStream<String> sourceStream = env.addSource(kafkaConsumer);

        // 3) 构建 Kafka Sink - 使用 KafkaUtils
        KafkaSink<String> kafkaSink = KafkaUtils.buildKafkaSink(
                "172.19.2.151:9092",
                "realtime_v3_order_comment_processed"
        );

        // 4) 处理数据并发送到 Kafka
        DataStream<String> processedStream = sourceStream.map(json -> {
            try {
                JSONObject obj = JSON.parseObject(json);
                JSONObject out = new JSONObject();

                // 复制字段
                out.put("id", obj.getLong("id"));
                out.put("order_id", obj.getString("order_id"));
                out.put("user_id", String.valueOf(obj.get("user_id")));
                out.put("product_id", obj.getString("product_id"));
                out.put("brand_series", obj.getString("brand_series"));
                out.put("product", obj.getString("product"));
                out.put("comment", obj.getString("comment"));
                out.put("processed_comment", obj.getString("processed_comment"));

                JSONArray sensitiveWords = obj.getJSONArray("sensitive_words");
                if (sensitiveWords == null) sensitiveWords = new JSONArray();
                out.put("sensitive_words", sensitiveWords);

                out.put("ts", obj.getLong("ts"));
                out.put("ds", obj.getLong("ds"));
                out.put("created_at", obj.getLong("created_at"));

                // 处理敏感词等级
                String level = "P2";
                String userFlag = "NORMAL";
                boolean blocked = false;
                int code = 0;

                for (Object w : sensitiveWords) {
                    String word = w.toString();
                    if (p0Words.contains(word)) {
                        level = "P0";
                        userFlag = "BLACK_P0";
                        blocked = true;
                        code = 356;
                        break;
                    }
                    if (p1Words.contains(word)) {
                        level = "P1";
                        userFlag = "BLACK_P1";
                        blocked = true;
                        code = 30;
                    }
                }

                out.put("sensitive_level", level);
                out.put("user_flag", userFlag);
                out.put("blocked", blocked);
                out.put("level_code", code);

                // ======== ⭐ 新增字段 ========
                String size = obj.getString("size");
                out.put("size", size);
                out.put("sale_num", tryParseInt(obj.get("sale_num")));
                out.put("sale_amount", tryParseDouble(obj.get("sale_amount")));
                out.put("total_amount", tryParseDouble(obj.get("total_amount")));

                // ⭐⭐⭐ 使用你的工具类：ClothingSizeConverter ⭐⭐⭐
                if (size != null && !size.isEmpty()) {
                    ClothingSizeConverter.SizeInfo info = ClothingSizeConverter.convertSize(size);

                    int h = info.getAverageHeight();
                    int w = info.getAverageWeight();

                    if (h > 0) {
                        out.put("height_avg", h + " cm");
                    } else {
                        out.put("height_avg", null);
                    }

                    if (w > 0) {
                        out.put("weight_avg", w + " kg");
                    } else {
                        out.put("weight_avg", null);
                    }
                } else {
                    out.put("height_avg", null);
                    out.put("weight_avg", null);
                }
                // =============================================

                // 打印到控制台
                System.out.println("============== 新数据 ==============");
                System.out.println(JSON.toJSONString(out, JSONWriter.Feature.PrettyFormat));

                // 返回 JSON 字符串用于 Kafka 发送
                return out.toJSONString();

            } catch (Exception e) {
                System.err.println("解析失败: " + json);
                e.printStackTrace();
                return null;
            }
        }).filter(Objects::nonNull);  // 过滤掉 null 值

        // 5) 将处理后的数据发送到 Kafka
        processedStream.sinkTo(kafkaSink);

        // 6) 可选：创建目标主题（如果不存在）
        String targetTopic = "realtime_v3_order_comment_processed";
        String bootstrapServers = "172.19.2.151:9092";

        // 检查主题是否存在，如果不存在则创建
        if (!KafkaUtils.kafkaTopicExists(bootstrapServers, targetTopic)) {
            System.out.println("创建目标 Kafka 主题: " + targetTopic);
            KafkaUtils.createKafkaTopic(bootstrapServers, targetTopic, 3, (short) 1, false);
        }

        env.execute("Kafka Comment Sensitive Processing and Sink to Kafka");
    }

    private static Double tryParseDouble(Object v) {
        if (v == null) return null;
        try {
            if (v instanceof Number) return ((Number) v).doubleValue();
            String s = v.toString().replace(",", "").trim();
            return s.isEmpty() ? null : Double.parseDouble(s);
        } catch (Exception e) { return null; }
    }

    private static Integer tryParseInt(Object v) {
        if (v == null) return null;
        try {
            if (v instanceof Number) return ((Number) v).intValue();
            return Integer.parseInt(v.toString().trim());
        } catch (Exception e) { return null; }
    }
}