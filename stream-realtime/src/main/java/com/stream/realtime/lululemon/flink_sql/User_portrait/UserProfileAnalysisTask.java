package com.stream.realtime.lululemon.flink_sql.User_portrait;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import java.time.LocalDateTime;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

/**
 * 用户画像分析处理函数
 */
public class UserProfileAnalysisTask extends KeyedProcessFunction<String, UserPathEvent, UserProfile> {

    private transient ValueState<UserProfile> userProfileState;

    @Override
    public void open(Configuration parameters) throws Exception {
        ValueStateDescriptor<UserProfile> descriptor = new ValueStateDescriptor<>(
                "userProfileState",
                UserProfile.class
        );
        userProfileState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(
            UserPathEvent event,
            Context context,
            Collector<UserProfile> collector) throws Exception {

        // 获取当前用户画像状态
        UserProfile currentProfile = userProfileState.value();
        if (currentProfile == null) {
            currentProfile = new UserProfile(event.getUserId());
        }

        // 解析事件时间
        LocalDateTime eventTime = parseEventTime(event);

        // 获取事件类型
        String eventType = extractEventType(event);

        // 更新用户画像
        currentProfile.addLoginEvent(eventTime, eventType);

        // 更新状态
        userProfileState.update(currentProfile);

        // 输出更新后的用户画像
        collector.collect(currentProfile);
    }

    /**
     * 解析事件时间 - 针对您的数据格式
     */
    private LocalDateTime parseEventTime(UserPathEvent event) {
        try {
            Object ts = event.getTs();

            if (ts instanceof Long) {
                long timestamp = (Long) ts;
                // 根据您的数据，ts可能是秒级时间戳
                if (timestamp > 10000000000L) {
                    // 如果是毫秒级时间戳
                    return LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(timestamp),
                            ZoneId.systemDefault()
                    );
                } else {
                    // 如果是秒级时间戳（您的数据示例是秒级）
                    return LocalDateTime.ofInstant(
                            Instant.ofEpochSecond(timestamp),
                            ZoneId.systemDefault()
                    );
                }
            } else if (ts instanceof Integer) {
                int timestamp = (Integer) ts;
                // 秒级时间戳
                return LocalDateTime.ofInstant(
                        Instant.ofEpochSecond(timestamp),
                        ZoneId.systemDefault()
                );
            } else if (ts instanceof String) {
                String timeStr = (String) ts;
                return parseStringTimestamp(timeStr);
            }

        } catch (Exception e) {
            System.err.println("❌ 解析时间戳失败, 使用当前时间: " + e.getMessage());
        }

        // 使用当前时间作为备选
        return LocalDateTime.now();
    }

    /**
     * 解析字符串时间戳
     */
    private LocalDateTime parseStringTimestamp(String timeStr) {
        try {
            // 如果是数字字符串（时间戳）
            if (timeStr.matches("\\d+")) {
                long timestamp = Long.parseLong(timeStr);
                if (timestamp > 10000000000L) {
                    // 毫秒级
                    return LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(timestamp),
                            ZoneId.systemDefault()
                    );
                } else {
                    // 秒级
                    return LocalDateTime.ofInstant(
                            Instant.ofEpochSecond(timestamp),
                            ZoneId.systemDefault()
                    );
                }
            }
            // 如果是ISO格式
            else if (timeStr.contains("T")) {
                return LocalDateTime.parse(timeStr, DateTimeFormatter.ISO_DATE_TIME);
            }
        } catch (DateTimeParseException e) {
            System.err.println("❌ 解析时间字符串失败: " + timeStr);
        }
        return LocalDateTime.now();
    }

    /**
     * 提取事件类型 - 根据您的log_type字段
     */
    private String extractEventType(UserPathEvent event) {
        String eventType = event.getEventType();
        if (eventType == null) {
            return "unknown";
        }

        // 根据您的数据中的log_type进行映射
        switch (eventType.toLowerCase()) {
            case "payment":
            case "purchase":
            case "order":
                return "purchase";
            case "search":
            case "query":
                return "search";
            case "view":
            case "browse":
            case "pageview":
                return "browse";
            case "login":
            case "signin":
                return "login";
            default:
                // 对于其他事件类型，也认为是登录行为（用于统计登录天数）
                return "login_activity";
        }
    }
}