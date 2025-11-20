package com.stream.realtime.lululemon.flink_sql.page_Hot_words_national;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import lombok.SneakyThrows;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.stream.Collectors;

public class SearchTop10Task {

    private static final String kafkaTopic = "realtime_v3_logs";
    private static final String bootServerList = "172.19.2.151:9092";
    private static final String consumerGroup = "flink-search-top10";

    // Doris配置
    private static final String DORIS_JDBC_URL = "jdbc:mysql://localhost:9030/realtime_db?useSSL=false&characterEncoding=utf8&rewriteBatchedStatements=true";
    private static final String DORIS_USER = "root";
    private static final String DORIS_PASSWORD = "";

    @SneakyThrows
    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 配置checkpoint确保状态持久化
        env.enableCheckpointing(5000);
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");

        EnvironmentSettingUtils.defaultParameter(env);

        System.out.println("🚀 启动搜索词TOP10统计任务...");
        System.out.println("📡 Kafka服务器: " + bootServerList);
        System.out.println("📝 消费主题: " + kafkaTopic);
        System.out.println("👥 消费组: " + consumerGroup);

        DataStreamSource<String> kafka_source = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(
                        bootServerList,
                        kafkaTopic,
                        consumerGroup,
                        OffsetsInitializer.earliest()  // 改为earliest确保能收到数据
                ),
                WatermarkStrategy.noWatermarks(),
                "kafka Source"
        );

        // ==================== 添加详细的数据流调试 ====================

        // 1. 首先打印原始Kafka消息
        DataStream<String> rawDataStream = kafka_source
                .map(record -> {
                    System.out.println("====================================");
                    System.out.println("📥 收到原始Kafka消息:");
                    System.out.println(record);
                    System.out.println("====================================");
                    return record;
                })
                .name("原始消息打印");

        // ==================== 搜索词TOP10统计（全局统计） ====================
        DataStream<SearchEvent> searchStream = rawDataStream
                .map(jsonStr -> {
                    try {
                        System.out.println("🔄 开始解析JSON...");
                        JSONObject json = JSON.parseObject(jsonStr);
                        SearchEvent event = new SearchEvent();

                        String logType = json.getString("log_type");
                        event.setLogType(logType);
                        System.out.println("📋 日志类型: " + logType);

                        // 安全的用户ID处理
                        Object userIdObj = json.get("user_id");
                        if (userIdObj != null) {
                            if (userIdObj instanceof Number) {
                                event.setUserId(((Number) userIdObj).longValue());
                            } else if (userIdObj instanceof String) {
                                try {
                                    event.setUserId(Long.parseLong((String) userIdObj));
                                } catch (NumberFormatException e) {
                                    event.setUserId(0L);
                                }
                            }
                            System.out.println("👤 用户ID: " + event.getUserId());
                        } else {
                            event.setUserId(0L);
                            System.out.println("👤 用户ID: 未找到");
                        }

                        // 时间戳处理
                        Object tsObj = json.get("ts");
                        long timestamp;
                        if (tsObj != null) {
                            if (tsObj instanceof Number) {
                                timestamp = ((Number) tsObj).longValue();
                            } else if (tsObj instanceof String) {
                                try {
                                    timestamp = Long.parseLong((String) tsObj);
                                } catch (NumberFormatException e) {
                                    timestamp = System.currentTimeMillis() / 1000;
                                }
                            } else {
                                timestamp = System.currentTimeMillis() / 1000;
                            }
                        } else {
                            timestamp = System.currentTimeMillis() / 1000;
                        }
                        event.setTimestamp(timestamp);
                        System.out.println("⏰ 时间戳: " + timestamp);

                        // 只处理搜索事件
                        if ("search".equals(logType) && json.containsKey("keywords")) {
                            try {
                                List<String> keywords = json.getJSONArray("keywords")
                                        .toList(String.class);
                                event.setKeywords(keywords);
                                System.out.println("🎯 搜索关键词: " + keywords);
                            } catch (Exception e) {
                                event.setKeywords(new ArrayList<>());
                                System.out.println("❌ 解析关键词失败: " + e.getMessage());
                            }
                        } else {
                            event.setKeywords(new ArrayList<>());
                            if (!"search".equals(logType)) {
                                System.out.println("⏭️ 跳过非搜索事件，类型为: " + logType);
                            } else if (!json.containsKey("keywords")) {
                                System.out.println("❌ 搜索事件但没有keywords字段");
                            }
                        }

                        // 日期处理
                        Date date = new Date(timestamp * 1000L);
                        String eventDay = new SimpleDateFormat("yyyy-MM-dd").format(date);
                        event.setEventDay(eventDay);
                        System.out.println("📅 事件日期: " + eventDay);

                        System.out.println("✅ 解析完成");
                        return event;
                    } catch (Exception e) {
                        System.err.println("❌ 解析JSON失败: " + e.getMessage());
                        System.err.println("💥 原始数据: " + jsonStr);
                        SearchEvent defaultEvent = new SearchEvent();
                        defaultEvent.setLogType("unknown");
                        defaultEvent.setUserId(0L);
                        defaultEvent.setTimestamp(System.currentTimeMillis() / 1000);
                        defaultEvent.setEventDay(new SimpleDateFormat("yyyy-MM-dd").format(new Date()));
                        defaultEvent.setKeywords(new ArrayList<>());
                        return defaultEvent;
                    }
                })
                .filter(event -> {
                    boolean hasKeywords = event.getKeywords() != null && !event.getKeywords().isEmpty();
                    if (hasKeywords) {
                        System.out.println("🎉 过滤通过 - 有效的搜索事件，关键词: " + event.getKeywords());
                    } else {
                        System.out.println("🚫 过滤跳过 - 无关键词或关键词为空");
                    }
                    return hasKeywords;
                })
                .name("搜索事件过滤");

        // 搜索词统计（全局TOP10）- 与第一个代码完全一致
        DataStream<SearchKeywordsStats> statsStream = searchStream
                .keyBy(event -> "search_keywords")
                .process(new GlobalSearchKeywordsCounter())
                .name("搜索词TOP10统计处理");

        // ==================== 打印统计结果 ====================
        DataStream<SearchKeywordsStats> printedStream = statsStream
                .map(stats -> {
                    String result = formatTopKeywords(stats);
                    System.out.println("📊 ========== 统计结果 ==========");
                    System.out.println(result);
                    System.out.println("📊 =============================");
                    return stats;
                })
                .name("控制台打印");

        // ==================== 最后存储到Doris ====================
        printedStream
                .addSink(new DorisTop10Sink())
                .name("doris-top10-sink");

        System.out.println("🎬 开始执行Flink作业...");
        env.execute("搜索词TOP10统计分析-调试版");
    }

    // ==================== 简化的Doris Sink ====================
    public static class DorisTop10Sink extends RichSinkFunction<SearchKeywordsStats> {
        private transient Connection conn;
        private transient PreparedStatement ps;
        private int totalStoredCount = 0;

        @Override
        public void open(Configuration parameters) throws Exception {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver");
                conn = DriverManager.getConnection(DORIS_JDBC_URL, DORIS_USER, DORIS_PASSWORD);

                // 使用简单的INSERT语句
                String sql = "INSERT INTO search_keyword_daily_top10(event_date, keyword, search_count, rank_position, update_time) VALUES (?, ?, ?, ?, ?)";
                ps = conn.prepareStatement(sql);
                System.out.println("✅ Doris连接已建立 - 准备存储数据");
            } catch (Exception e) {
                System.err.println("❌ Doris连接失败: " + e.getMessage());
            }
        }

        @Override
        public void invoke(SearchKeywordsStats stats, Context context) throws Exception {
            if (ps == null || conn == null || conn.isClosed()) {
                System.err.println("⚠️ Doris连接不可用，跳过存储");
                return;
            }

            try {
                ps.clearBatch();
                List<Map.Entry<String, Long>> topKeywords = stats.getTopKeywords();
                int batchCount = 0;

                for (int i = 0; i < topKeywords.size(); i++) {
                    Map.Entry<String, Long> entry = topKeywords.get(i);
                    ps.setString(1, stats.getEventDay());
                    ps.setString(2, entry.getKey());
                    ps.setLong(3, entry.getValue());
                    ps.setInt(4, i + 1);
                    ps.setString(5, new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                    ps.addBatch();
                    batchCount++;
                }

                if (batchCount > 0) {
                    int[] results = ps.executeBatch();
                    int successCount = Arrays.stream(results).sum();
                    totalStoredCount += successCount;
                    System.out.println("💾 Doris存储: " + successCount + " 条记录 (" + stats.getEventDay() + ")");
                }
            } catch (Exception e) {
                System.err.println("❌ 存储到Doris失败: " + e.getMessage());
            }
        }

        @Override
        public void close() throws Exception {
            try {
                if (ps != null) ps.close();
                if (conn != null) conn.close();
            } catch (Exception e) {
                System.err.println("关闭连接失败: " + e.getMessage());
            }
            System.out.println("✅ Doris连接已关闭 - 总共存储 " + totalStoredCount + " 条记录");
        }
    }

    // ==================== 格式化输出方法 ====================
    private static String formatTopKeywords(SearchKeywordsStats stats) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n🔥 搜索词TOP10统计 (").append(stats.getEventDay()).append(")\n");
        sb.append("═══════════════════════════════════════\n");

        List<Map.Entry<String, Long>> topKeywords = stats.getTopKeywords();
        for (int i = 0; i < topKeywords.size(); i++) {
            Map.Entry<String, Long> entry = topKeywords.get(i);
            String rankEmoji = getRankEmoji(i + 1);
            sb.append(String.format("%s 第%-2d名: %-10s - %d次搜索\n",
                    rankEmoji, i + 1, entry.getKey(), entry.getValue()));
        }

        sb.append("═══════════════════════════════════════\n");
        sb.append(String.format("📈 今日总搜索量: %d | 总搜索词数: %d\n",
                stats.getTotalSearches(), stats.getUniqueKeywords()));

        return sb.toString();
    }

    private static String getRankEmoji(int rank) {
        switch (rank) {
            case 1: return "🥇";
            case 2: return "🥈";
            case 3: return "🥉";
            case 4: case 5: return "⭐";
            default: return "🔸";
        }
    }

    // ==================== 数据类保持不变 ====================
    public static class SearchEvent {
        private String logType;
        private Long userId;
        private Long timestamp;
        private String eventDay;
        private List<String> keywords;

        public String getLogType() { return logType; }
        public void setLogType(String logType) { this.logType = logType; }
        public Long getUserId() { return userId; }
        public void setUserId(Long userId) { this.userId = userId; }
        public Long getTimestamp() { return timestamp; }
        public void setTimestamp(Long timestamp) { this.timestamp = timestamp; }
        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
        public List<String> getKeywords() { return keywords; }
        public void setKeywords(List<String> keywords) { this.keywords = keywords; }
    }

    public static class SearchKeywordsStats {
        private String eventDay;
        private List<Map.Entry<String, Long>> topKeywords;
        private Long totalSearches;
        private Integer uniqueKeywords;

        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
        public List<Map.Entry<String, Long>> getTopKeywords() { return topKeywords; }
        public void setTopKeywords(List<Map.Entry<String, Long>> topKeywords) { this.topKeywords = topKeywords; }
        public Long getTotalSearches() { return totalSearches; }
        public void setTotalSearches(Long totalSearches) { this.totalSearches = totalSearches; }
        public Integer getUniqueKeywords() { return uniqueKeywords; }
        public void setUniqueKeywords(Integer uniqueKeywords) { this.uniqueKeywords = uniqueKeywords; }
    }

    // ==================== 全局搜索词统计处理器 ====================
    public static class GlobalSearchKeywordsCounter extends KeyedProcessFunction<String, SearchEvent, SearchKeywordsStats> {
        private transient MapState<String, Long> keywordCountState;
        private transient ValueState<Long> totalSearchesState;
        private transient ValueState<String> currentDayState;

        @Override
        public void open(Configuration parameters) throws Exception {
            MapStateDescriptor<String, Long> keywordCountDesc =
                    new MapStateDescriptor<>("keyword-count", String.class, Long.class);
            keywordCountState = getRuntimeContext().getMapState(keywordCountDesc);

            totalSearchesState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("total-searches", Long.class, 0L));

            currentDayState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("current-day", String.class, ""));

            System.out.println("🔄 状态初始化完成");
        }

        @Override
        public void processElement(SearchEvent event, Context ctx, Collector<SearchKeywordsStats> out) throws Exception {
            System.out.println("🔄 开始处理搜索事件...");

            Long totalSearches = totalSearchesState.value() != null ? totalSearchesState.value() : 0L;
            String currentDay = currentDayState.value();

            String eventDay = event.getEventDay();

            if (currentDay == null || !currentDay.equals(eventDay)) {
                currentDayState.update(eventDay);
                System.out.println("📅 日期更新: " + eventDay);
            }

            // 处理每个搜索关键词
            for (String keyword : event.getKeywords()) {
                if (keyword != null && !keyword.trim().isEmpty()) {
                    Long currentCount = keywordCountState.get(keyword);
                    if (currentCount == null) {
                        currentCount = 0L;
                    }
                    keywordCountState.put(keyword, currentCount + 1);
                    System.out.println("🔤 关键词计数更新: " + keyword + " -> " + (currentCount + 1));
                }
            }

            totalSearches++;
            totalSearchesState.update(totalSearches);
            System.out.println("📈 总搜索量: " + totalSearches);

            // 获取TOP10关键词
            List<Map.Entry<String, Long>> topKeywords = getTopKeywords(10);
            Integer uniqueKeywords = getUniqueKeywordsCount();

            SearchKeywordsStats stats = new SearchKeywordsStats();
            stats.setEventDay(eventDay);
            stats.setTopKeywords(topKeywords);
            stats.setTotalSearches(totalSearches);
            stats.setUniqueKeywords(uniqueKeywords);

            System.out.println("✅ 统计完成，输出结果");
            out.collect(stats);
        }

        private List<Map.Entry<String, Long>> getTopKeywords(int n) throws Exception {
            List<Map.Entry<String, Long>> allKeywords = new ArrayList<>();
            for (Map.Entry<String, Long> entry : keywordCountState.entries()) {
                allKeywords.add(entry);
            }
            allKeywords.sort((a, b) -> Long.compare(b.getValue(), a.getValue()));
            return allKeywords.stream().limit(n).collect(Collectors.toList());
        }

        private Integer getUniqueKeywordsCount() throws Exception {
            int count = 0;
            for (Iterator<String> it = keywordCountState.keys().iterator(); it.hasNext();) {
                it.next();
                count++;
            }
            return count;
        }
    }
}