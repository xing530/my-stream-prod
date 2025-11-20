package com.stream.realtime.lululemon.flink_sql.page_Hot_words_national;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import lombok.SneakyThrows;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;

public class PageViewStatsTask {

    private static final String KAFKA_TOPIC = "realtime_v3_logs";
    private static final String BOOT_SERVER_LIST = "172.19.2.151:9092";
    private static final String CONSUMER_GROUP = "flink-daily-page";

    private static final String DORIS_JDBC_URL = "jdbc:mysql://localhost:9030/realtime_db?useSSL=false&characterEncoding=utf8";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";

    @SneakyThrows
    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        EnvironmentSettingUtils.defaultParameter(env);

        DataStreamSource<String> kafkaSource = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(
                        BOOT_SERVER_LIST,
                        KAFKA_TOPIC,
                        CONSUMER_GROUP,
                        OffsetsInitializer.earliest()
                ),
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        DataStream<PageViewEvent> pageViewStream = kafkaSource
                .map(PageViewStatsTask::parsePageViewEvent)
                .filter(e -> e.getPageType() != null && e.getEventDay() != null);

        DataStream<DailyPageStats> pageStatsStream = pageViewStream
                .keyBy(e -> e.getEventDay() + "_" + e.getPageType())
                .process(new DailyPageViewCounter());

        pageStatsStream.addSink(new JdbcDorisSink()).name("jdbc-doris-sink");

        env.execute("每日页面访问统计");
    }

    private static PageViewEvent parsePageViewEvent(String jsonStr) {
        JSONObject json = JSON.parseObject(jsonStr);
        PageViewEvent event = new PageViewEvent();
        event.setPageType(json.getString("log_type"));
        Long ts = json.getLong("ts");
        event.setTimestamp(ts);
        if (ts != null) {
            event.setEventDay(new SimpleDateFormat("yyyy-MM-dd").format(new Date(ts * 1000L)));
        }
        return event;
    }

    // ------------------ JDBC Sink（无事务，Doris 自动提交） ------------------
    public static class JdbcDorisSink extends RichSinkFunction<DailyPageStats> {

        private Connection conn;
        private PreparedStatement pstmt;
        private java.util.List<DailyPageStats> buffer;
        private final int batchSize = 100;

        @Override
        public void open(Configuration parameters) throws Exception {
            conn = DriverManager.getConnection(DORIS_JDBC_URL, DORIS_USERNAME, DORIS_PASSWORD);
            String sql = "INSERT INTO daily_page_stats(event_day, page_type, daily_pv, create_time) VALUES (?,?,?,?)";
            pstmt = conn.prepareStatement(sql);
            buffer = new ArrayList<>();
        }

        @Override
        public void invoke(DailyPageStats stats, Context context) throws Exception {
            buffer.add(stats);
            if (buffer.size() >= batchSize) {
                flush();
            }
        }

        @Override
        public void close() throws Exception {
            if (!buffer.isEmpty()) {
                flush();
            }
            if (pstmt != null) pstmt.close();
            if (conn != null) conn.close();
        }

        private void flush() throws Exception {
            for (DailyPageStats stats : buffer) {
                pstmt.setDate(1, java.sql.Date.valueOf(stats.getEventDay()));
                pstmt.setString(2, stats.getPageType());
                pstmt.setLong(3, stats.getDailyPv());
                pstmt.setString(4, new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                pstmt.addBatch();
            }
            pstmt.executeBatch();
            buffer.clear();
        }
    }

    // ------------------ 数据模型 ------------------
    public static class PageViewEvent {
        private String pageType;
        private Long timestamp;
        private String eventDay;

        public String getPageType() { return pageType; }
        public void setPageType(String pageType) { this.pageType = pageType; }
        public Long getTimestamp() { return timestamp; }
        public void setTimestamp(Long timestamp) { this.timestamp = timestamp; }
        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
    }

    public static class DailyPageStats {
        private String eventDay;
        private String pageType;
        private Long dailyPv;

        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
        public String getPageType() { return pageType; }
        public void setPageType(String pageType) { this.pageType = pageType; }
        public Long getDailyPv() { return dailyPv; }
        public void setDailyPv(Long dailyPv) { this.dailyPv = dailyPv; }
    }

    // ------------------ 统计逻辑：每天每个页面的 PV ------------------
    public static class DailyPageViewCounter extends KeyedProcessFunction<String, PageViewEvent, DailyPageStats> {
        private ValueState<Long> pvState;

        @Override
        public void open(Configuration parameters) throws Exception {
            pvState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("pv", Long.class, 0L));
        }

        @Override
        public void processElement(PageViewEvent event, Context ctx, Collector<DailyPageStats> out) throws Exception {
            Long pv = pvState.value();
            if (pv == null) pv = 0L;
            pv++;
            pvState.update(pv);

            String[] parts = ctx.getCurrentKey().split("_", 2);
            DailyPageStats stats = new DailyPageStats();
            stats.setEventDay(parts[0]);
            stats.setPageType(parts[1]);
            stats.setDailyPv(pv);
            out.collect(stats);
        }
    }
}