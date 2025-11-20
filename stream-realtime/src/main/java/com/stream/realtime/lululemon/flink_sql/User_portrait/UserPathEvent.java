package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.alibaba.fastjson2.JSONObject;
import java.time.LocalDateTime;

/**
 * 用户路径事件
 */
public class UserPathEvent {
    private String userId;
    private String eventType;
    private Object ts; // 使用ts字段作为时间戳
    private JSONObject properties;

    public static UserPathEvent fromJson(String jsonStr) {
        try {
            JSONObject json = JSONObject.parseObject(jsonStr);
            UserPathEvent event = new UserPathEvent();

            // 处理用户ID，可能是数字或字符串
            Object userIdObj = json.get("user_id");
            if (userIdObj instanceof Number) {
                event.setUserId(String.valueOf(userIdObj));
            } else {
                event.setUserId(json.getString("user_id"));
            }

            // 使用log_type作为事件类型
            event.setEventType(json.getString("log_type"));

            // 使用ts字段作为时间戳
            event.setTs(json.get("ts"));

            // 将整个JSON对象作为properties，便于后续扩展
            event.setProperties(json);

            return event;
        } catch (Exception e) {
            System.err.println("❌ 解析JSON失败: " + jsonStr + ", 错误: " + e.getMessage());
            return null;
        }
    }

    public boolean isValid() {
        return userId != null && !userId.trim().isEmpty() &&
                eventType != null && !eventType.trim().isEmpty() &&
                ts != null;
    }

    // Getter and Setter methods
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    public Object getTs() { return ts; }
    public void setTs(Object ts) { this.ts = ts; }
    public JSONObject getProperties() { return properties; }
    public void setProperties(JSONObject properties) { this.properties = properties; }

    @Override
    public String toString() {
        return "UserPathEvent{" +
                "userId='" + userId + '\'' +
                ", eventType='" + eventType + '\'' +
                ", ts=" + ts +
                '}';
    }
}