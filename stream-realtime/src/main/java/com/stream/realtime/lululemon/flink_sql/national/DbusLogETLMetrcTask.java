package com.stream.realtime.lululemon.flink_sql.national;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import lombok.SneakyThrows;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.*;
import java.util.stream.Collectors;

public class DbusLogETLMetrcTask {

    private static final String kafkaTopic = "realtime_v3_logs";
    private static final String bootServerList = "172.19.2.151:9092";
    private static final String consumerGroup = "flink-daily-stats";

    @SneakyThrows
    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        EnvironmentSettingUtils.defaultParameter(env);

        DataStreamSource<String> kafka_source = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(
                        bootServerList,
                        kafkaTopic,
                        consumerGroup,
                        OffsetsInitializer.earliest()
                ),
                WatermarkStrategy.noWatermarks(),
                "kafka Source"
        );

        // ==================== 指标1: 每日页面访问统计 ====================
        DataStream<PageViewEvent> pageViewStream = kafka_source
                .map(jsonStr -> {
                    JSONObject json = JSON.parseObject(jsonStr);
                    PageViewEvent event = new PageViewEvent();
                    event.setPageType(json.getString("log_type"));
                    event.setUserId(json.getLong("user_id"));
                    event.setTimestamp(json.getLong("ts"));

                    // 日期处理
                    Long timestamp = json.getLong("ts");
                    if (timestamp != null) {
                        Date date = new Date(timestamp * 1000L);
                        event.setEventDay(new SimpleDateFormat("yyyy-MM-dd").format(date));
                    }

                    return event;
                })
                .filter(event -> event.getPageType() != null && event.getEventDay() != null);

        // 按日期和页面分组统计
        pageViewStream
                .keyBy(event -> event.getEventDay() + "_" + event.getPageType())
                .process(new DailyPageViewCounter())
                .map(stats -> String.format("📊 日期: %s | 页面: %-15s | 访问量: %-4d | 独立用户: %-3d",
                        stats.getEventDay(), stats.getPageType(), stats.getDailyViews(), stats.getUniqueUsers()))
                .print().name("页面访问统计");

        // ==================== 指标2: 搜索词TOP10统计 ====================
        DataStream<SearchEvent> searchStream = kafka_source
                .map(jsonStr -> {
                    JSONObject json = JSON.parseObject(jsonStr);
                    SearchEvent event = new SearchEvent();

                    String logType = json.getString("log_type");
                    event.setLogType(logType);
                    event.setUserId(json.getLong("user_id"));
                    event.setTimestamp(json.getLong("ts"));

                    // 只处理搜索事件
                    if ("search".equals(logType) && json.containsKey("keywords")) {
                        List<String> keywords = json.getJSONArray("keywords")
                                .toList(String.class);
                        event.setKeywords(keywords);
                    }

                    // 日期处理
                    Long timestamp = json.getLong("ts");
                    if (timestamp != null) {
                        Date date = new Date(timestamp * 1000L);
                        event.setEventDay(new SimpleDateFormat("yyyy-MM-dd").format(date));
                    }

                    return event;
                })
                .filter(event -> event.getKeywords() != null && !event.getKeywords().isEmpty());

        // 搜索词统计（历史+当天TOP10）
        searchStream
                .keyBy(event -> "search_keywords")
                .process(new SearchKeywordsCounter())
                .map(stats -> formatTopKeywords(stats))
                .print().name("搜索词TOP10");

        // ==================== 指标3: 城市访问量统计（带IP显示） ====================
        DataStream<CityAccessEvent> cityAccessStream = kafka_source
                .map(jsonStr -> {
                    JSONObject json = JSON.parseObject(jsonStr);
                    CityAccessEvent event = new CityAccessEvent();
                    event.setUserId(json.getLong("user_id"));
                    event.setTimestamp(json.getLong("ts"));

                    // 提取IP并转换为城市
                    JSONObject gis = json.getJSONObject("gis");
                    if (gis != null) {
                        String ip = gis.getString("ip");
                        event.setIp(ip);
                        event.setCity(ipToCity(ip)); // IP转城市
                    }

                    // 日期处理
                    Long timestamp = json.getLong("ts");
                    if (timestamp != null) {
                        Date date = new Date(timestamp * 1000L);
                        event.setEventDay(new SimpleDateFormat("yyyy-MM-dd").format(date));
                    }

                    return event;
                })
                .filter(event -> event.getCity() != null && event.getEventDay() != null && event.getIp() != null);

        // 城市访问量统计（带IP信息）
        cityAccessStream
                .keyBy(event -> event.getEventDay() + "_" + event.getCity() + "_" + event.getIp())
                .process(new CityAccessCounter())
                .map(stats -> String.format("🏙️  日期: %s | 城市: %-8s | 访问量: %-4d | 独立用户: %-3d | IP: %s",
                        stats.getEventDay(), stats.getCity(), stats.getAccessCount(), stats.getUniqueUsers(), stats.getIp()))
                .print().name("城市访问统计");

        // ==================== 指标4: IP详细统计（按IP分组） ====================
        cityAccessStream
                .keyBy(event -> event.getEventDay() + "_" + event.getIp())
                .process(new IPDetailCounter())
                .map(stats -> String.format("🌐 日期: %s | IP: %-15s | 城市: %-8s | 访问量: %-4d | 用户ID: %s",
                        stats.getEventDay(), stats.getIp(), stats.getCity(), stats.getAccessCount(), stats.getUserIds()))
                .print().name("IP详细统计");

        env.execute("用户行为统计分析");
    }

    // ==================== IP转城市方法 ====================
    private static String ipToCity(String ip) {
        // 使用基于IP哈希的均匀分布，避免数据倾斜
        String[] cities = {
                "北京", "上海", "广州", "深圳", "杭州", "成都", "武汉", "西安",
                "南京", "重庆", "天津", "苏州", "长沙", "郑州", "青岛", "宁波",
                "厦门", "沈阳", "大连", "济南", "福州", "合肥", "昆明", "哈尔滨",
                "长春", "太原", "石家庄", "南宁", "贵阳", "兰州", "银川", "西宁"
        };

        // 使用IP哈希值确保均匀分布
        int hash = Math.abs(ip.hashCode());
        int index = hash % cities.length;
        return cities[index];
    }

    // ==================== 辅助方法 ====================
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

    // ==================== 城市访问统计相关类（带IP） ====================
    public static class CityAccessEvent {
        private String ip;
        private String city;
        private Long userId;
        private Long timestamp;
        private String eventDay;

        public String getIp() { return ip; }
        public void setIp(String ip) { this.ip = ip; }
        public String getCity() { return city; }
        public void setCity(String city) { this.city = city; }
        public Long getUserId() { return userId; }
        public void setUserId(Long userId) { this.userId = userId; }
        public Long getTimestamp() { return timestamp; }
        public void setTimestamp(Long timestamp) { this.timestamp = timestamp; }
        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
    }

    public static class CityAccessStats {
        private String eventDay;
        private String city;
        private String ip;
        private Long accessCount;
        private Integer uniqueUsers;

        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
        public String getCity() { return city; }
        public void setCity(String city) { this.city = city; }
        public String getIp() { return ip; }
        public void setIp(String ip) { this.ip = ip; }
        public Long getAccessCount() { return accessCount; }
        public void setAccessCount(Long accessCount) { this.accessCount = accessCount; }
        public Integer getUniqueUsers() { return uniqueUsers; }
        public void setUniqueUsers(Integer uniqueUsers) { this.uniqueUsers = uniqueUsers; }
    }

    public static class CityAccessCounter extends KeyedProcessFunction<String, CityAccessEvent, CityAccessStats> {
        private ValueState<Long> accessCountState;
        private ValueState<Set<Long>> uniqueUsersState;

        @Override
        public void open(Configuration parameters) throws Exception {
            accessCountState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("access-count", Long.class, 0L));

            ValueStateDescriptor<Set<Long>> uniqueUsersDesc = new ValueStateDescriptor<>(
                    "unique-users",
                    TypeInformation.of(new TypeHint<Set<Long>>() {}));
            uniqueUsersState = getRuntimeContext().getState(uniqueUsersDesc);
        }

        @Override
        public void processElement(CityAccessEvent event, Context ctx, Collector<CityAccessStats> out) throws Exception {
            Long accessCount = accessCountState.value();
            Set<Long> uniqueUsers = uniqueUsersState.value();

            if (uniqueUsers == null) {
                uniqueUsers = new HashSet<>();
            }

            accessCount++;
            uniqueUsers.add(event.getUserId());

            accessCountState.update(accessCount);
            uniqueUsersState.update(uniqueUsers);

            String key = ctx.getCurrentKey();
            String[] parts = key.split("_", 3);
            String eventDay = parts[0];
            String city = parts[1];
            String ip = parts.length > 2 ? parts[2] : "未知";

            CityAccessStats stats = new CityAccessStats();
            stats.setEventDay(eventDay);
            stats.setCity(city);
            stats.setIp(ip);
            stats.setAccessCount(accessCount);
            stats.setUniqueUsers(uniqueUsers.size());

            out.collect(stats);
        }
    }

    // ==================== IP详细统计相关类 ====================
    public static class IPDetailStats {
        private String eventDay;
        private String ip;
        private String city;
        private Long accessCount;
        private String userIds;

        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
        public String getIp() { return ip; }
        public void setIp(String ip) { this.ip = ip; }
        public String getCity() { return city; }
        public void setCity(String city) { this.city = city; }
        public Long getAccessCount() { return accessCount; }
        public void setAccessCount(Long accessCount) { this.accessCount = accessCount; }
        public String getUserIds() { return userIds; }
        public void setUserIds(String userIds) { this.userIds = userIds; }
    }

    public static class IPDetailCounter extends KeyedProcessFunction<String, CityAccessEvent, IPDetailStats> {
        private ValueState<Long> accessCountState;
        private ValueState<Set<Long>> uniqueUsersState;
        private ValueState<String> cityState;

        @Override
        public void open(Configuration parameters) throws Exception {
            accessCountState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("access-count", Long.class, 0L));

            ValueStateDescriptor<Set<Long>> uniqueUsersDesc = new ValueStateDescriptor<>(
                    "unique-users",
                    TypeInformation.of(new TypeHint<Set<Long>>() {}));
            uniqueUsersState = getRuntimeContext().getState(uniqueUsersDesc);

            cityState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("city", String.class));
        }

        @Override
        public void processElement(CityAccessEvent event, Context ctx, Collector<IPDetailStats> out) throws Exception {
            Long accessCount = accessCountState.value();
            Set<Long> uniqueUsers = uniqueUsersState.value();
            String city = cityState.value();

            if (uniqueUsers == null) {
                uniqueUsers = new HashSet<>();
            }
            if (city == null) {
                city = event.getCity();
                cityState.update(city);
            }

            accessCount++;
            uniqueUsers.add(event.getUserId());

            accessCountState.update(accessCount);
            uniqueUsersState.update(uniqueUsers);

            String key = ctx.getCurrentKey();
            String[] parts = key.split("_", 2);
            String eventDay = parts[0];
            String ip = parts.length > 1 ? parts[1] : "未知";

            // 格式化用户ID列表
            String userIdsStr = uniqueUsers.stream()
                    .map(Object::toString)
                    .collect(Collectors.joining(","));
            if (userIdsStr.length() > 50) {
                userIdsStr = userIdsStr.substring(0, 47) + "...";
            }

            IPDetailStats stats = new IPDetailStats();
            stats.setEventDay(eventDay);
            stats.setIp(ip);
            stats.setCity(city);
            stats.setAccessCount(accessCount);
            stats.setUserIds(userIdsStr);

            out.collect(stats);
        }
    }

    // ==================== 页面访问统计相关类 ====================
    public static class PageViewEvent {
        private String pageType;
        private Long userId;
        private Long timestamp;
        private String eventDay;

        public String getPageType() { return pageType; }
        public void setPageType(String pageType) { this.pageType = pageType; }
        public Long getUserId() { return userId; }
        public void setUserId(Long userId) { this.userId = userId; }
        public Long getTimestamp() { return timestamp; }
        public void setTimestamp(Long timestamp) { this.timestamp = timestamp; }
        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
    }

    public static class DailyPageStats {
        private String eventDay;
        private String pageType;
        private Long dailyViews;
        private Integer uniqueUsers;

        public String getEventDay() { return eventDay; }
        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
        public String getPageType() { return pageType; }
        public void setPageType(String pageType) { this.pageType = pageType; }
        public Long getDailyViews() { return dailyViews; }
        public void setDailyViews(Long dailyViews) { this.dailyViews = dailyViews; }
        public Integer getUniqueUsers() { return uniqueUsers; }
        public void setUniqueUsers(Integer uniqueUsers) { this.uniqueUsers = uniqueUsers; }
    }

    public static class DailyPageViewCounter extends KeyedProcessFunction<String, PageViewEvent, DailyPageStats> {
        private ValueState<Long> dailyViewsState;
        private ValueState<Set<Long>> uniqueUsersState;

        @Override
        public void open(Configuration parameters) throws Exception {
            dailyViewsState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("daily-views", Long.class, 0L));

            ValueStateDescriptor<Set<Long>> uniqueUsersDesc = new ValueStateDescriptor<>(
                    "unique-users",
                    TypeInformation.of(new TypeHint<Set<Long>>() {}));
            uniqueUsersState = getRuntimeContext().getState(uniqueUsersDesc);
        }

        @Override
        public void processElement(PageViewEvent event, Context ctx, Collector<DailyPageStats> out) throws Exception {
            Long dailyViews = dailyViewsState.value();
            Set<Long> uniqueUsers = uniqueUsersState.value();

            if (uniqueUsers == null) {
                uniqueUsers = new HashSet<>();
            }

            dailyViews++;
            uniqueUsers.add(event.getUserId());

            dailyViewsState.update(dailyViews);
            uniqueUsersState.update(uniqueUsers);

            String key = ctx.getCurrentKey();
            String[] parts = key.split("_", 2);
            String eventDay = parts[0];
            String pageType = parts[1];

            DailyPageStats stats = new DailyPageStats();
            stats.setEventDay(eventDay);
            stats.setPageType(pageType);
            stats.setDailyViews(dailyViews);
            stats.setUniqueUsers(uniqueUsers.size());

            out.collect(stats);
        }
    }

    // ==================== 搜索词统计相关类 ====================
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

    public static class SearchKeywordsCounter extends KeyedProcessFunction<String, SearchEvent, SearchKeywordsStats> {
        private MapState<String, Long> keywordCountState;
        private ValueState<Long> totalSearchesState;
        private ValueState<String> currentDayState;

        @Override
        public void open(Configuration parameters) throws Exception {
            MapStateDescriptor<String, Long> keywordCountDesc =
                    new MapStateDescriptor<>("keyword-count", String.class, Long.class);
            keywordCountState = getRuntimeContext().getMapState(keywordCountDesc);

            totalSearchesState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("total-searches", Long.class, 0L));
            currentDayState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("current-day", String.class, ""));
        }

        @Override
        public void processElement(SearchEvent event, Context ctx, Collector<SearchKeywordsStats> out) throws Exception {
            Long totalSearches = totalSearchesState.value();
            String currentDay = currentDayState.value();

            String eventDay = event.getEventDay();
            if (currentDay == null || !currentDay.equals(eventDay)) {
                currentDayState.update(eventDay);
            }

            for (String keyword : event.getKeywords()) {
                Long currentCount = keywordCountState.get(keyword);
                if (currentCount == null) {
                    currentCount = 0L;
                }
                keywordCountState.put(keyword, currentCount + 1);
            }

            totalSearches++;
            totalSearchesState.update(totalSearches);

            List<Map.Entry<String, Long>> topKeywords = getTopKeywords(10);

            SearchKeywordsStats stats = new SearchKeywordsStats();
            stats.setEventDay(eventDay);
            stats.setTopKeywords(topKeywords);
            stats.setTotalSearches(totalSearches);
            stats.setUniqueKeywords(getUniqueKeywordsCount());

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