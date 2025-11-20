//package com.stream.realtime.lululemon.flink_cdc.sensitive_word;
//
//import com.alibaba.fastjson2.JSON;
//import com.alibaba.fastjson2.JSONObject;
//
//import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
//import org.apache.flink.streaming.api.datastream.DataStream;
//
//import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
//import org.apache.flink.api.common.serialization.SimpleStringSchema;
//
//import java.nio.file.Files;
//import java.nio.file.Paths;
//import java.util.*;
//import java.util.stream.Collectors;
//import java.util.Properties;
//
//public class kafka_realtime_v3_order_comment_to_doris {
//
//    public static void main(String[] args) throws Exception {
//
//        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//
//        // ===================
//        // 1) 加载敏感词，构建 AC 自动机
//        // ===================
//        Map<String, String> wordLevelMap = new HashMap<>();
//
//        Files.lines(Paths.get("data2/a1.txt"))
//                .map(String::trim).filter(s -> !s.isEmpty())
//                .forEach(w -> wordLevelMap.put(w, "P0"));
//
//        Files.lines(Paths.get("data2/a2.txt"))
//                .map(String::trim).filter(s -> !s.isEmpty())
//                .forEach(w -> wordLevelMap.put(w, "P1"));
//
//        System.out.println("P0 词数量=" + wordLevelMap.entrySet().stream().filter(e -> e.getValue().equals("P0")).count());
//        System.out.println("P1 词数量=" + wordLevelMap.entrySet().stream().filter(e -> e.getValue().equals("P1")).count());
//
//        SensitiveAC ac = new SensitiveAC(wordLevelMap);
//
//
//        // ===================
//        // 2) Kafka 源
//        // ===================
//        Properties props = new Properties();
//        props.setProperty("bootstrap.servers", "172.19.2.151:9092");
//        props.setProperty("group.id", "flink-comment-consumer-" + System.currentTimeMillis());
//        props.setProperty("auto.offset.reset", "earliest");
//
//        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
//                "realtime_v3_order_comment",
//                new SimpleStringSchema(),
//                props
//        );
//
//        DataStream<String> sourceStream = env.addSource(kafkaConsumer);
//
//
//        // ===================
//        // 3) AC 自动机敏感词处理
//        // ===================
//        DataStream<String> processedStream = sourceStream.map(json -> {
//
//            JSONObject obj = JSON.parseObject(json);
//
//            String comment = obj.getString("processed_comment");
//            if (comment == null) comment = obj.getString("comment");
//
//            SensitiveResult rst = ac.check(comment);
//
//            obj.put("sensitive_level", rst.level);
//            obj.put("user_flag", rst.userFlag);
//            obj.put("blocked", rst.blocked);
//            obj.put("level_code", rst.levelCode);
//            obj.put("hit_sensitive_words", rst.hitWords);
//
//            return obj.toJSONString();
//        });
//
//        // 输出
//        processedStream.print();
//
//        env.execute("Kafka Comment Sensitive AC Automaton");
//    }
//}
