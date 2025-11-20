//
//package com.stream.realtime.lululemon.flink_sql.path_analysis_and_device_count;
//
//import com.alibaba.fastjson2.JSON;
//import com.alibaba.fastjson2.JSONObject;
//import com.stream.core.EnvironmentSettingUtils;
//import com.stream.core.KafkaUtils;
//import lombok.SneakyThrows;
//import org.apache.flink.api.common.eventtime.WatermarkStrategy;
//import org.apache.flink.api.common.state.*;
//import org.apache.flink.api.common.typeinfo.TypeHint;
//import org.apache.flink.api.common.typeinfo.TypeInformation;
//import org.apache.flink.configuration.Configuration;
//import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
//import org.apache.flink.streaming.api.datastream.DataStream;
//import org.apache.flink.streaming.api.datastream.DataStreamSource;
//import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
//import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
//import org.apache.flink.util.Collector;
//
//import java.text.SimpleDateFormat;
//import java.util.*;
//import java.util.stream.Collectors;
//
//public class UserPathAnalysisTask {
//
//    private static final String kafkaTopic = "realtime_v3_logs";
//    private static final String bootServerList = "172.19.2.151:9092";
//    private static final String consumerGroup = "flink-individual-path";
//
//    @SneakyThrows
//    public static void main(String[] args) {
//        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//        env.setParallelism(1);
//        EnvironmentSettingUtils.defaultParameter(env);
//
//        DataStreamSource<String> kafka_source = env.fromSource(
//                KafkaUtils.buildKafkaSecureSource(
//                        bootServerList,
//                        kafkaTopic,
//                        consumerGroup,
//                        OffsetsInitializer.earliest()
//                ),
//                WatermarkStrategy.noWatermarks(),
//                "kafka Source"
//        );
//
//        // ==================== 用户个体路径分析 ====================
//        DataStream<UserPathEvent> userPathStream = kafka_source
//                .map(jsonStr -> {
//                    try {
//                        JSONObject json = JSON.parseObject(jsonStr);
//                        UserPathEvent event = new UserPathEvent();
//
//                        event.setUserId(json.getLong("user_id"));
//                        event.setPageType(json.getString("log_type"));
//
//                        Long timestamp = json.getLong("ts");
//                        event.setTimestamp(timestamp);
//
//                        // 生成用户专属会话ID
//                        event.setSessionId(generateSessionId(json.getLong("user_id"), timestamp));
//
//                        // 日期处理
//                        if (timestamp != null) {
//                            Date date = new Date(timestamp * 1000L);
//                            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
//                            event.setEventDay(sdf.format(date));
//
//                            // 添加完整日期时间
//                            SimpleDateFormat fullSdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
//                            event.setEventDateTime(fullSdf.format(date));
//                        }
//
//                        // 设备信息提取 - 保留设备统计
//                        JSONObject deviceInfo = json.getJSONObject("device");
//                        if (deviceInfo != null) {
//                            event.setPlatform(deviceInfo.getString("plat")); // iOS / Android
//                            event.setDeviceBrand(deviceInfo.getString("brand"));
//                            event.setDeviceModel(deviceInfo.getString("device"));
//                            event.setOsVersion(deviceInfo.getString("platv"));
//                            event.setAppVersion(deviceInfo.getString("softv"));
//                        }
//
//                        return event;
//                    } catch (Exception e) {
//                        System.err.println("解析用户路径事件失败: " + jsonStr);
//                        return null;
//                    }
//                })
//                .filter(event -> event != null &&
//                        event.getPageType() != null &&
//                        event.getEventDay() != null &&
//                        event.getUserId() != null)
//                .name("用户个体路径数据解析");
//
//        // 按用户ID进行分组，分析每个用户的路径
//        userPathStream
//                .keyBy(UserPathEvent::getUserId)
//                .process(new IndividualUserPathAnalyzer())
//                .map(stats -> formatIndividualPathAnalysis(stats))
//                .print().name("用户个体路径分析");
//
//        env.execute("用户个体路径分析任务");
//    }
//
//    // ==================== 辅助方法 ====================
//    private static String generateSessionId(Long userId, Long timestamp) {
//        // 使用10分钟会话窗口
//        long sessionWindow = timestamp / (10 * 60);
//        return userId + "_" + sessionWindow;
//    }
//
//    private static String formatTimestamp(Long timestamp) {
//        if (timestamp == null) return "未知";
//        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
//        return sdf.format(new Date(timestamp * 1000L));
//    }
//
//    private static String formatDuration(Long seconds) {
//        if (seconds == null || seconds == 0) return "0秒";
//
//        long hours = seconds / 3600;
//        long minutes = (seconds % 3600) / 60;
//        long secs = seconds % 60;
//
//        if (hours > 0) {
//            return String.format("%d小时%d分钟%d秒", hours, minutes, secs);
//        } else if (minutes > 0) {
//            return String.format("%d分钟%d秒", minutes, secs);
//        } else {
//            return String.format("%d秒", secs);
//        }
//    }
//
//    private static String formatIndividualPathAnalysis(IndividualUserPathStats stats) {
//        StringBuilder sb = new StringBuilder();
//        sb.append("\n👤 用户 ").append(stats.getUserId()).append(" 访问分析\n");
//        sb.append("══════════════════════════════════════════════════════════\n");
//
//        // 今日访问统计
//        sb.append("首次访问: ").append(formatTimestamp(stats.getFirstVisitTime())).append("\n");
//        sb.append("最后访问: ").append(formatTimestamp(stats.getLastVisitTime())).append("\n");
//        sb.append("总访问时长: ").append(formatDuration(stats.getTotalVisitDuration())).append("\n");
//        sb.append("今日访问页面: ").append(stats.getDailyPageViews()).append("次\n");
//
//        // 今日访问路径
//        List<String> dailyVisitPath = stats.getDailyVisitPath();
//        if (dailyVisitPath != null && !dailyVisitPath.isEmpty()) {
//            sb.append("今日访问路径: ");
//            String pathStr = String.join(" → ", dailyVisitPath);
//            sb.append(pathStr).append("\n");
//        } else {
//            sb.append("今日访问路径: 暂无数据\n");
//        }
//
//        // 连续登录统计
//        sb.append("连续登录天数: ").append(stats.getConsecutiveDays()).append("天\n");
//
//        // 设备使用统计 - 保留设备统计
//        if (stats.getDeviceStats() != null) {
//            sb.append(formatDeviceStats(stats.getDeviceStats(), stats.getCurrentDay()));
//        }
//
//        sb.append("══════════════════════════════════════════════════════════\n");
//        return sb.toString();
//    }
//
//    private static String formatDeviceStats(DeviceStatistics deviceStats, String currentDay) {
//        StringBuilder sb = new StringBuilder();
//        sb.append("设备使用统计 (").append(currentDay).append("):\n");
//
//        // 平台分布
//        Map<String, Integer> platformDistribution = deviceStats.getPlatformDistribution();
//        if (platformDistribution != null && !platformDistribution.isEmpty()) {
//            sb.append("   平台: ");
//            platformDistribution.forEach((platform, count) -> {
//                String platformName = "iOS".equalsIgnoreCase(platform) ? "iOS" :
//                        "android".equalsIgnoreCase(platform) ? "Android" : platform;
//                sb.append(String.format("%s(%d次) ", platformName, count));
//            });
//            sb.append("\n");
//        }
//
//        // 设备品牌分布
//        Map<String, Integer> brandDistribution = deviceStats.getBrandDistribution();
//        if (brandDistribution != null && !brandDistribution.isEmpty()) {
//            sb.append("   品牌: ");
//            brandDistribution.entrySet().stream()
//                    .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
//                    .limit(3)
//                    .forEach(entry -> {
//                        String brandName = getBrandDisplayName(entry.getKey());
//                        sb.append(String.format("%s(%d次) ", brandName, entry.getValue()));
//                    });
//            sb.append("\n");
//        }
//
//        // 设备型号分布
//        Map<String, Integer> modelDistribution = deviceStats.getModelDistribution();
//        if (modelDistribution != null && !modelDistribution.isEmpty()) {
//            sb.append("   型号: ");
//            modelDistribution.entrySet().stream()
//                    .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
//                    .limit(2)
//                    .forEach(entry -> {
//                        sb.append(String.format("%s(%d次) ", entry.getKey(), entry.getValue()));
//                    });
//            sb.append("\n");
//        }
//
//        // App版本分布
//        Map<String, Integer> appVersionDistribution = deviceStats.getAppVersionDistribution();
//        if (appVersionDistribution != null && !appVersionDistribution.isEmpty()) {
//            sb.append("   App版本: ");
//            appVersionDistribution.entrySet().stream()
//                    .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
//                    .limit(2)
//                    .forEach(entry -> {
//                        sb.append(String.format("v%s(%d次) ", entry.getKey(), entry.getValue()));
//                    });
//            sb.append("\n");
//        }
//
//        // 添加数据更新时间
//        sb.append("   数据更新时间: ").append(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date())).append("\n");
//
//        return sb.toString();
//    }
//
//    private static String getBrandDisplayName(String brand) {
//        if (brand == null) return "未知";
//        switch (brand.toLowerCase()) {
//            case "苹果": return "Apple";
//            case "华为": return "Huawei";
//            case "小米": return "Xiaomi";
//            case "oppo": return "OPPO";
//            case "vivo": return "VIVO";
//            case "三星": return "Samsung";
//            case "荣耀": return "Honor";
//            default: return brand;
//        }
//    }
//
//    private static String getPageDisplayName(String pageType) {
//        switch (pageType) {
//            case "home": return "首页";
//            case "product_list": return "商品列表";
//            case "product_detail": return "商品详情";
//            case "cart": return "购物车";
//            case "order": return "订单页";
//            case "payment": return "支付页";
//            case "search": return "搜索页";
//            default: return pageType;
//        }
//    }
//
//    // 计算连续登录天数
//    private static int calculateConsecutiveDays(Set<String> loginDates) {
//        if (loginDates == null || loginDates.isEmpty()) return 0;
//
//        List<String> sortedDates = loginDates.stream()
//                .sorted()
//                .collect(Collectors.toList());
//
//        int consecutive = 1;
//        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
//        Calendar cal = Calendar.getInstance();
//
//        try {
//            for (int i = sortedDates.size() - 1; i > 0; i--) {
//                Date currentDate = sdf.parse(sortedDates.get(i));
//                Date previousDate = sdf.parse(sortedDates.get(i - 1));
//
//                cal.setTime(currentDate);
//                cal.add(Calendar.DAY_OF_MONTH, -1);
//                Date expectedPreviousDate = cal.getTime();
//
//                if (sdf.format(expectedPreviousDate).equals(sdf.format(previousDate))) {
//                    consecutive++;
//                } else {
//                    break;
//                }
//            }
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//
//        return consecutive;
//    }
//
//    // ==================== 数据模型类 ====================
//    public static class UserPathEvent {
//        private Long userId;
//        private String pageType;
//        private Long timestamp;
//        private String eventDay;
//        private String eventDateTime; // 新增：完整日期时间
//        private String sessionId;
//        private String platform;
//        private String deviceBrand;
//        private String deviceModel;
//        private String osVersion;
//        private String appVersion;
//
//        // getters and setters
//        public Long getUserId() { return userId; }
//        public void setUserId(Long userId) { this.userId = userId; }
//        public String getPageType() { return pageType; }
//        public void setPageType(String pageType) { this.pageType = pageType; }
//        public Long getTimestamp() { return timestamp; }
//        public void setTimestamp(Long timestamp) { this.timestamp = timestamp; }
//        public String getEventDay() { return eventDay; }
//        public void setEventDay(String eventDay) { this.eventDay = eventDay; }
//        public String getEventDateTime() { return eventDateTime; }
//        public void setEventDateTime(String eventDateTime) { this.eventDateTime = eventDateTime; }
//        public String getSessionId() { return sessionId; }
//        public void setSessionId(String sessionId) { this.sessionId = sessionId; }
//        public String getPlatform() { return platform; }
//        public void setPlatform(String platform) { this.platform = platform; }
//        public String getDeviceBrand() { return deviceBrand; }
//        public void setDeviceBrand(String deviceBrand) { this.deviceBrand = deviceBrand; }
//        public String getDeviceModel() { return deviceModel; }
//        public void setDeviceModel(String deviceModel) { this.deviceModel = deviceModel; }
//        public String getOsVersion() { return osVersion; }
//        public void setOsVersion(String osVersion) { this.osVersion = osVersion; }
//        public String getAppVersion() { return appVersion; }
//        public void setAppVersion(String appVersion) { this.appVersion = appVersion; }
//    }
//
//    public static class IndividualUserPathStats {
//        private Long userId;
//        private String currentDay;
//        private Long firstVisitTime;
//        private Long lastVisitTime;
//        private Long totalVisitDuration;
//        private Integer dailyPageViews;
//        private List<String> dailyVisitPath;
//        private Integer consecutiveDays;
//        private DeviceStatistics deviceStats; // 保留设备统计
//        private String dataUpdateTime; // 新增：数据更新时间
//
//        // getters and setters
//        public Long getUserId() { return userId; }
//        public void setUserId(Long userId) { this.userId = userId; }
//        public String getCurrentDay() { return currentDay; }
//        public void setCurrentDay(String currentDay) { this.currentDay = currentDay; }
//        public Long getFirstVisitTime() { return firstVisitTime; }
//        public void setFirstVisitTime(Long firstVisitTime) { this.firstVisitTime = firstVisitTime; }
//        public Long getLastVisitTime() { return lastVisitTime; }
//        public void setLastVisitTime(Long lastVisitTime) { this.lastVisitTime = lastVisitTime; }
//        public Long getTotalVisitDuration() { return totalVisitDuration; }
//        public void setTotalVisitDuration(Long totalVisitDuration) { this.totalVisitDuration = totalVisitDuration; }
//        public Integer getDailyPageViews() { return dailyPageViews; }
//        public void setDailyPageViews(Integer dailyPageViews) { this.dailyPageViews = dailyPageViews; }
//        public List<String> getDailyVisitPath() { return dailyVisitPath; }
//        public void setDailyVisitPath(List<String> dailyVisitPath) { this.dailyVisitPath = dailyVisitPath; }
//        public Integer getConsecutiveDays() { return consecutiveDays; }
//        public void setConsecutiveDays(Integer consecutiveDays) { this.consecutiveDays = consecutiveDays; }
//        public DeviceStatistics getDeviceStats() { return deviceStats; }
//        public void setDeviceStats(DeviceStatistics deviceStats) { this.deviceStats = deviceStats; }
//        public String getDataUpdateTime() { return dataUpdateTime; }
//        public void setDataUpdateTime(String dataUpdateTime) { this.dataUpdateTime = dataUpdateTime; }
//    }
//
//    public static class DeviceStatistics {
//        private Map<String, Integer> platformDistribution;
//        private Map<String, Integer> brandDistribution;
//        private Map<String, Integer> modelDistribution;
//        private Map<String, Integer> appVersionDistribution;
//        private String dataDate; // 新增：数据日期
//
//        public DeviceStatistics() {
//            this.platformDistribution = new HashMap<>();
//            this.brandDistribution = new HashMap<>();
//            this.modelDistribution = new HashMap<>();
//            this.appVersionDistribution = new HashMap<>();
//        }
//
//        // getters and setters
//        public Map<String, Integer> getPlatformDistribution() { return platformDistribution; }
//        public void setPlatformDistribution(Map<String, Integer> platformDistribution) { this.platformDistribution = platformDistribution; }
//        public Map<String, Integer> getBrandDistribution() { return brandDistribution; }
//        public void setBrandDistribution(Map<String, Integer> brandDistribution) { this.brandDistribution = brandDistribution; }
//        public Map<String, Integer> getModelDistribution() { return modelDistribution; }
//        public void setModelDistribution(Map<String, Integer> modelDistribution) { this.modelDistribution = modelDistribution; }
//        public Map<String, Integer> getAppVersionDistribution() { return appVersionDistribution; }
//        public void setAppVersionDistribution(Map<String, Integer> appVersionDistribution) { this.appVersionDistribution = appVersionDistribution; }
//        public String getDataDate() { return dataDate; }
//        public void setDataDate(String dataDate) { this.dataDate = dataDate; }
//    }
//
//    // ==================== 个体用户路径分析器 ====================
//    public static class IndividualUserPathAnalyzer extends KeyedProcessFunction<Long, UserPathEvent, IndividualUserPathStats> {
//        private transient ValueState<Long> firstVisitTimeState;
//        private transient ValueState<Long> lastVisitTimeState;
//        private transient ListState<String> dailyVisitPathState;
//        private transient ValueState<Integer> dailyPageViewsState;
//        private transient ValueState<String> currentDayState;
//
//        // 连续登录相关状态
//        private transient ValueState<Set<String>> loginDatesState;
//
//        // 设备统计状态 - 保留设备统计
//        private transient MapState<String, Integer> platformDistributionState;
//        private transient MapState<String, Integer> brandDistributionState;
//        private transient MapState<String, Integer> modelDistributionState;
//        private transient MapState<String, Integer> appVersionDistributionState;
//
//        @Override
//        public void open(Configuration parameters) throws Exception {
//            // 时间相关状态
//            firstVisitTimeState = getRuntimeContext().getState(
//                    new ValueStateDescriptor<>("first-visit-time", Long.class));
//            lastVisitTimeState = getRuntimeContext().getState(
//                    new ValueStateDescriptor<>("last-visit-time", Long.class));
//            dailyPageViewsState = getRuntimeContext().getState(
//                    new ValueStateDescriptor<>("daily-page-views", Integer.class, 0));
//            currentDayState = getRuntimeContext().getState(
//                    new ValueStateDescriptor<>("current-day", String.class, ""));
//            dailyVisitPathState = getRuntimeContext().getListState(
//                    new ListStateDescriptor<>("daily-visit-path", String.class));
//
//            // 连续登录相关状态
//            loginDatesState = getRuntimeContext().getState(
//                    new ValueStateDescriptor<>("login-dates", TypeInformation.of(new TypeHint<Set<String>>() {})));
//
//            // 设备统计状态 - 保留设备统计
//            platformDistributionState = getRuntimeContext().getMapState(
//                    new MapStateDescriptor<>("platform-distribution", String.class, Integer.class));
//            brandDistributionState = getRuntimeContext().getMapState(
//                    new MapStateDescriptor<>("brand-distribution", String.class, Integer.class));
//            modelDistributionState = getRuntimeContext().getMapState(
//                    new MapStateDescriptor<>("model-distribution", String.class, Integer.class));
//            appVersionDistributionState = getRuntimeContext().getMapState(
//                    new MapStateDescriptor<>("app-version-distribution", String.class, Integer.class));
//        }
//
//        @Override
//        public void processElement(UserPathEvent event, Context ctx, Collector<IndividualUserPathStats> out) throws Exception {
//            Long userId = ctx.getCurrentKey();
//            Long currentTime = event.getTimestamp();
//            String pageType = event.getPageType();
//            String currentDay = currentDayState.value();
//            String eventDay = event.getEventDay();
//
//            // 日期切换处理
//            if (currentDay == null || !currentDay.equals(eventDay)) {
//                // 新的一天，重置日统计
//                dailyPageViewsState.update(0);
//                dailyVisitPathState.clear();
//                currentDayState.update(eventDay);
//            }
//
//            // 更新登录日期
//            updateLoginDates(eventDay);
//
//            // 更新首次访问时间
//            Long firstVisitTime = firstVisitTimeState.value();
//            if (firstVisitTime == null || currentTime < firstVisitTime) {
//                firstVisitTimeState.update(currentTime);
//            }
//
//            // 更新最后访问时间
//            Long lastVisitTime = lastVisitTimeState.value();
//            if (lastVisitTime == null || currentTime > lastVisitTime) {
//                lastVisitTimeState.update(currentTime);
//            }
//
//            // 更新今日页面访问数
//            Integer dailyPageViews = dailyPageViewsState.value();
//            dailyPageViewsState.update(dailyPageViews + 1);
//
//            // 更新设备统计 - 保留设备统计
//            updateDeviceStatistics(event);
//
//            // 更新今日访问路径
//            updateDailyVisitPath(pageType);
//
//            // 生成统计结果
//            IndividualUserPathStats stats = generateStats(userId, eventDay);
//            out.collect(stats);
//        }
//
//        private void updateLoginDates(String eventDay) throws Exception {
//            Set<String> loginDates = loginDatesState.value();
//            if (loginDates == null) {
//                loginDates = new HashSet<>();
//            }
//            loginDates.add(eventDay);
//            loginDatesState.update(loginDates);
//        }
//
//        private void updateDeviceStatistics(UserPathEvent event) throws Exception {
//            // 更新平台分布
//            if (event.getPlatform() != null) {
//                String platform = event.getPlatform();
//                Integer platformCount = platformDistributionState.get(platform);
//                platformDistributionState.put(platform, (platformCount == null ? 0 : platformCount) + 1);
//            }
//
//            // 更新品牌分布
//            if (event.getDeviceBrand() != null) {
//                String brand = event.getDeviceBrand();
//                Integer brandCount = brandDistributionState.get(brand);
//                brandDistributionState.put(brand, (brandCount == null ? 0 : brandCount) + 1);
//            }
//
//            // 更新型号分布
//            if (event.getDeviceModel() != null) {
//                String model = event.getDeviceModel();
//                Integer modelCount = modelDistributionState.get(model);
//                modelDistributionState.put(model, (modelCount == null ? 0 : modelCount) + 1);
//            }
//
//            // 更新App版本分布
//            if (event.getAppVersion() != null) {
//                String appVersion = event.getAppVersion();
//                Integer appCount = appVersionDistributionState.get(appVersion);
//                appVersionDistributionState.put(appVersion, (appCount == null ? 0 : appCount) + 1);
//            }
//        }
//
//        private void updateDailyVisitPath(String pageType) throws Exception {
//            dailyVisitPathState.add(pageType);
//        }
//
//        private IndividualUserPathStats generateStats(Long userId, String eventDay) throws Exception {
//            IndividualUserPathStats stats = new IndividualUserPathStats();
//            stats.setUserId(userId);
//            stats.setCurrentDay(eventDay);
//
//            // 时间范围
//            Long firstVisitTime = firstVisitTimeState.value();
//            Long lastVisitTime = lastVisitTimeState.value();
//            stats.setFirstVisitTime(firstVisitTime);
//            stats.setLastVisitTime(lastVisitTime);
//
//            // 计算总访问时长
//            if (firstVisitTime != null && lastVisitTime != null) {
//                stats.setTotalVisitDuration(lastVisitTime - firstVisitTime);
//            } else {
//                stats.setTotalVisitDuration(0L);
//            }
//
//            // 今日统计
//            stats.setDailyPageViews(dailyPageViewsState.value());
//
//            // 今日访问路径
//            List<String> dailyVisitPath = new ArrayList<>();
//            for (String page : dailyVisitPathState.get()) {
//                dailyVisitPath.add(getPageDisplayName(page));
//            }
//            stats.setDailyVisitPath(dailyVisitPath);
//
//            // 连续登录统计
//            Set<String> loginDates = loginDatesState.value();
//            if (loginDates != null) {
//                stats.setConsecutiveDays(calculateConsecutiveDays(loginDates));
//            } else {
//                stats.setConsecutiveDays(0);
//            }
//
//            // 设备统计 - 保留设备统计
//            DeviceStatistics deviceStats = generateDeviceStatistics(eventDay);
//            stats.setDeviceStats(deviceStats);
//
//            // 设置数据更新时间
//            stats.setDataUpdateTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
//
//            return stats;
//        }
//
//        private DeviceStatistics generateDeviceStatistics(String currentDay) throws Exception {
//            DeviceStatistics deviceStats = new DeviceStatistics();
//
//            // 设置数据日期
//            deviceStats.setDataDate(currentDay);
//
//            // 平台分布
//            for (Map.Entry<String, Integer> entry : platformDistributionState.entries()) {
//                deviceStats.getPlatformDistribution().put(entry.getKey(), entry.getValue());
//            }
//
//            // 品牌分布
//            for (Map.Entry<String, Integer> entry : brandDistributionState.entries()) {
//                deviceStats.getBrandDistribution().put(entry.getKey(), entry.getValue());
//            }
//
//            // 型号分布
//            for (Map.Entry<String, Integer> entry : modelDistributionState.entries()) {
//                deviceStats.getModelDistribution().put(entry.getKey(), entry.getValue());
//            }
//
//            // App版本分布
//            for (Map.Entry<String, Integer> entry : appVersionDistributionState.entries()) {
//                deviceStats.getAppVersionDistribution().put(entry.getKey(), entry.getValue());
//            }
//
//            return deviceStats;
//        }
//    }
//}


package com.stream.realtime.lululemon.flink_sql.path_analysis_and_device_count;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import lombok.Data;
import lombok.SneakyThrows;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.text.SimpleDateFormat;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 用户个体路径 & 设备统计 → 单文件版 → 双写 Doris
 */
public class UserPathAnalysisTask {

    private static final String kafkaTopic = "realtime_v3_logs";
    private static final String bootServerList = "172.19.2.151:9092";
    private static final String consumerGroup = "flink-individual-path";

    /* Doris 连接常量 */
    private static final String DORIS_URL      = "jdbc:mysql://172.19.2.151:9030/realtime_db?useSSL=false&serverTimezone=Asia/Shanghai";
    private static final String DORIS_USER     = "root";
    private static final String DORIS_PASSWORD = "";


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
                        OffsetsInitializer.earliest()),
                WatermarkStrategy.noWatermarks(),
                "kafka Source");

        /* 1. 解析事件 */
        DataStream<UserPathEvent> userPathStream = kafka_source
                .map(new JsonToUserPathEvent())
                .filter(Objects::nonNull)
                .name("parse-event");

        /* 2. 计算指标（复用原 Analyzer） */
        DataStream<IndividualUserPathStats> statsStream = userPathStream
                .keyBy(UserPathEvent::getUserId)
                .process(new IndividualUserPathAnalyzer());

        /* 3. 路径指标 → Doris */
        statsStream.map(new StatsToPathRow())
                .addSink(JdbcSink.sink(
                        "INSERT INTO realtime_db.user_path_stats " +
                                "(dt,user_id,first_visit_time,last_visit_time,visit_duration_s,daily_pv,daily_path,consecutive_days,update_time) " +
                                "VALUES (?,?,?,?,?,?,?,?,?)",
                        (ps, r) -> {
                            ps.setString(1, r.dt);
                            ps.setLong(2, r.userId);
                            ps.setString(3, r.firstVisitTime);
                            ps.setString(4, r.lastVisitTime);
                            ps.setLong(5, r.visitDurationS);
                            ps.setInt(6, r.dailyPv);
                            ps.setString(7, r.dailyPath);
                            ps.setInt(8, r.consecutiveDays);
                            ps.setString(9, r.updateTime);
                        },
                        JdbcExecutionOptions.builder().withBatchSize(1).build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl(DORIS_URL)
                                .withDriverName("com.mysql.cj.jdbc.Driver")
                                .withUsername(DORIS_USER)
                                .withPassword(DORIS_PASSWORD)
                                .build()))
                .name("doris-path");

        /* 4. 设备指标 → Doris */
        statsStream.flatMap(new StatsToDeviceRows())
                .addSink(JdbcSink.sink(
                        "INSERT INTO realtime_db.user_device_stats " +
                                "(dt,user_id,platform,device_brand,device_model,app_version,pv,update_time) " +
                                "VALUES (?,?,?,?,?,?,?,?)",
                        (ps, r) -> {
                            ps.setString(1, r.dt);
                            ps.setLong(2, r.userId);
                            ps.setString(3, r.platform);
                            ps.setString(4, r.deviceBrand);
                            ps.setString(5, r.deviceModel);
                            ps.setString(6, r.appVersion);
                            ps.setInt(7, r.pv);
                            ps.setString(8, r.updateTime);
                        },
                        JdbcExecutionOptions.builder().withBatchSize(1).build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl(DORIS_URL)
                                .withDriverName("com.mysql.cj.jdbc.Driver")
                                .withUsername(DORIS_USER)
                                .withPassword(DORIS_PASSWORD)
                                .build()))
                .name("doris-device");

        env.execute("UserPathAnalysis2Doris");
    }

    /* ---------------- 解析函数 ---------------- */
    public static class JsonToUserPathEvent implements org.apache.flink.api.common.functions.MapFunction<String, UserPathEvent> {
        @Override
        public UserPathEvent map(String jsonStr) throws Exception {
            try {
                JSONObject json = JSON.parseObject(jsonStr);
                UserPathEvent e = new UserPathEvent();
                e.setUserId(json.getLong("user_id"));
                e.setPageType(json.getString("log_type"));
                Long ts = json.getLong("ts");
                e.setTimestamp(ts);
                if (ts != null) {
                    Date d = new Date(ts * 1000L);
                    e.setEventDay(new SimpleDateFormat("yyyy-MM-dd").format(d));
                    e.setEventDateTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(d));
                }
                JSONObject dev = json.getJSONObject("device");
                if (dev != null) {
                    e.setPlatform(dev.getString("plat"));
                    e.setDeviceBrand(dev.getString("brand"));
                    e.setDeviceModel(dev.getString("device"));
                    e.setAppVersion(dev.getString("softv"));
                }
                return e;
            } catch (Exception ex) {
                return null;
            }
        }
    }

    /* ---------------- 分析函数 ---------------- */
    public static class IndividualUserPathAnalyzer extends KeyedProcessFunction<Long, UserPathEvent, IndividualUserPathStats> {
        private ValueState<Long> firstVisitTimeState;
        private ValueState<Long> lastVisitTimeState;
        private ValueState<Integer> dailyPageViewsState;
        private ValueState<String> currentDayState;
        private ListState<String> dailyVisitPathState;
        private ValueState<Set<String>> loginDatesState;
        private MapState<String, Integer> platformDistState;
        private MapState<String, Integer> brandDistState;
        private MapState<String, Integer> modelDistState;
        private MapState<String, Integer> appVersionDistState;

        @Override
        public void open(Configuration parameters) throws Exception {
            firstVisitTimeState = getRuntimeContext().getState(new ValueStateDescriptor<>("first", Long.class));
            lastVisitTimeState = getRuntimeContext().getState(new ValueStateDescriptor<>("last", Long.class));
            dailyPageViewsState = getRuntimeContext().getState(new ValueStateDescriptor<>("pv", Integer.class, 0));
            currentDayState = getRuntimeContext().getState(new ValueStateDescriptor<>("day", String.class, ""));
            dailyVisitPathState = getRuntimeContext().getListState(new ListStateDescriptor<>("path", String.class));
            loginDatesState = getRuntimeContext().getState(new ValueStateDescriptor<>("dates", TypeInformation.of(new TypeHint<Set<String>>() {})));
            platformDistState = getRuntimeContext().getMapState(new MapStateDescriptor<>("plat", String.class, Integer.class));
            brandDistState = getRuntimeContext().getMapState(new MapStateDescriptor<>("brand", String.class, Integer.class));
            modelDistState = getRuntimeContext().getMapState(new MapStateDescriptor<>("model", String.class, Integer.class));
            appVersionDistState = getRuntimeContext().getMapState(new MapStateDescriptor<>("appv", String.class, Integer.class));
        }

        @Override
        public void processElement(UserPathEvent e, Context ctx, Collector<IndividualUserPathStats> out) throws Exception {
            Long uid = ctx.getCurrentKey();
            Long ts = e.getTimestamp();
            String day = e.getEventDay();
            String currDay = currentDayState.value();
            if (!day.equals(currDay)) {
                dailyPageViewsState.update(0);
                dailyVisitPathState.clear();
                currentDayState.update(day);
            }
            /* 时间 */
            Long first = firstVisitTimeState.value();
            if (first == null || ts < first) firstVisitTimeState.update(ts);
            Long last = lastVisitTimeState.value();
            if (last == null || ts > last) lastVisitTimeState.update(ts);
            /* PV & 路径 */
            dailyPageViewsState.update(dailyPageViewsState.value() + 1);
            dailyVisitPathState.add(e.getPageType());
            /* 登录日期 */
            Set<String> dates = loginDatesState.value();
            if (dates == null) dates = new HashSet<>();
            dates.add(day);
            loginDatesState.update(dates);
            /* 设备 */
            incMap(platformDistState, e.getPlatform());
            incMap(brandDistState, e.getDeviceBrand());
            incMap(modelDistState, e.getDeviceModel());
            incMap(appVersionDistState, e.getAppVersion());

            /* 输出结果 */
            IndividualUserPathStats stats = new IndividualUserPathStats();
            stats.setUserId(uid);
            stats.setCurrentDay(day);
            stats.setFirstVisitTime(firstVisitTimeState.value());
            stats.setLastVisitTime(lastVisitTimeState.value());
            stats.setTotalVisitDuration((lastVisitTimeState.value() - firstVisitTimeState.value()));
            stats.setDailyPageViews(dailyPageViewsState.value());

            List<String> path = new ArrayList<>();
            dailyVisitPathState.get().forEach(p -> path.add(UserPathAnalysisTask.getPageDisplayName(p)));
            stats.setDailyVisitPath(path);
            stats.setConsecutiveDays(UserPathAnalysisTask.calculateConsecutiveDays(dates));


            DeviceStatistics dev = new DeviceStatistics();
            dev.setDataDate(day);
            copyMap(dev.getPlatformDistribution(), platformDistState);
            copyMap(dev.getBrandDistribution(), brandDistState);
            copyMap(dev.getModelDistribution(), modelDistState);
            copyMap(dev.getAppVersionDistribution(), appVersionDistState);
            stats.setDeviceStats(dev);
            stats.setDataUpdateTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
            out.collect(stats);
        }

        private void incMap(MapState<String, Integer> map, String key) throws Exception {
            if (key == null) return;
            Integer v = map.get(key);
            map.put(key, v == null ? 1 : v + 1);
        }

        private void copyMap(Map<String, Integer> target, MapState<String, Integer> source) throws Exception {
            target.clear();
            for (Map.Entry<String, Integer> e : source.entries()) target.put(e.getKey(), e.getValue());
        }
    }

    /* ---------------- 转 Doris 行对象 ---------------- */
    public static class StatsToPathRow implements org.apache.flink.api.common.functions.MapFunction<IndividualUserPathStats, DorisPathRow> {
        @Override
        public DorisPathRow map(IndividualUserPathStats s) throws Exception {
            DorisPathRow r = new DorisPathRow();
            r.dt = s.getCurrentDay();
            r.userId = s.getUserId();
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            r.firstVisitTime = sdf.format(new Date(s.getFirstVisitTime() * 1000L));
            r.lastVisitTime  = sdf.format(new Date(s.getLastVisitTime()  * 1000L));
            r.visitDurationS = s.getTotalVisitDuration();
            r.dailyPv        = s.getDailyPageViews();
            r.dailyPath      = String.join("→", s.getDailyVisitPath());
            r.consecutiveDays= s.getConsecutiveDays();
            r.updateTime     = s.getDataUpdateTime();
            return r;
        }
    }

    public static class StatsToDeviceRows implements org.apache.flink.api.common.functions.FlatMapFunction<IndividualUserPathStats, DorisDeviceRow> {
        @Override
        public void flatMap(IndividualUserPathStats s, Collector<DorisDeviceRow> out) throws Exception {
            DeviceStatistics d = s.getDeviceStats();
            String dt = s.getCurrentDay();
            long uid = s.getUserId();
            String updateTime = s.getDataUpdateTime();
            /* 笛卡尔积展开，各维度组合写一行 */
            d.getPlatformDistribution().forEach((plat, platPv) ->
                    d.getBrandDistribution().forEach((brand, brandPv) ->
                            d.getModelDistribution().forEach((model, modelPv) ->
                                    d.getAppVersionDistribution().forEach((ver, verPv) -> {
                                        DorisDeviceRow r = new DorisDeviceRow();
                                        r.dt = dt;
                                        r.userId = uid;
                                        r.platform = plat;
                                        r.deviceBrand = brand;
                                        r.deviceModel = model;
                                        r.appVersion = ver;
                                        r.pv = Math.min(platPv, Math.min(brandPv, Math.min(modelPv, verPv)));
                                        r.updateTime = updateTime;
                                        out.collect(r);
                                    }))));
        }
    }

    /* ---------------- POJO ---------------- */
    @Data
    public static class UserPathEvent {
        private Long userId;
        private String pageType;
        private Long timestamp;
        private String eventDay;
        private String eventDateTime;
        private String sessionId;
        private String platform;
        private String deviceBrand;
        private String deviceModel;
        private String osVersion;
        private String appVersion;
    }

    @Data
    public static class DeviceStatistics {
        private Map<String, Integer> platformDistribution = new HashMap<>();
        private Map<String, Integer> brandDistribution = new HashMap<>();
        private Map<String, Integer> modelDistribution = new HashMap<>();
        private Map<String, Integer> appVersionDistribution = new HashMap<>();
        private String dataDate;
    }

    @Data
    public static class IndividualUserPathStats {
        private Long userId;
        private String currentDay;
        private Long firstVisitTime;
        private Long lastVisitTime;
        private Long totalVisitDuration;
        private Integer dailyPageViews;
        private List<String> dailyVisitPath;
        private Integer consecutiveDays;
        private DeviceStatistics deviceStats;
        private String dataUpdateTime;
    }

    @Data
    public static class DorisPathRow {
        public String dt;
        public long userId;
        public String firstVisitTime;
        public String lastVisitTime;
        public long visitDurationS;
        public int dailyPv;
        public String dailyPath;
        public int consecutiveDays;
        public String updateTime;
    }

    @Data
    public static class DorisDeviceRow {
        public String dt;
        public long userId;
        public String platform;
        public String deviceBrand;
        public String deviceModel;
        public String appVersion;
        public int pv;
        public String updateTime;
    }

    /* ====================== 工具方法 ====================== */
    public static String getPageDisplayName(String pageType) {
        if (pageType == null) return "未知";
        switch (pageType) {
            case "home": return "首页";
            case "product_list": return "商品列表";
            case "product_detail": return "商品详情";
            case "cart": return "购物车";
            case "order": return "订单页";
            case "payment": return "支付页";
            case "search": return "搜索页";
            default: return pageType;
        }
    }

    public static int calculateConsecutiveDays(Set<String> loginDates) {
        if (loginDates == null || loginDates.isEmpty()) return 0;
        List<String> sorted = loginDates.stream().sorted().collect(Collectors.toList());
        int consecutive = 1;
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
        Calendar cal = Calendar.getInstance();
        try {
            for (int i = sorted.size() - 1; i > 0; i--) {
                Date curr = sdf.parse(sorted.get(i));
                cal.setTime(curr);
                cal.add(Calendar.DAY_OF_MONTH, -1);
                if (sdf.format(cal.getTime()).equals(sorted.get(i - 1))) {
                    consecutive++;
                } else break;
            }
        } catch (Exception ignore) {}
        return consecutive;
    }
}