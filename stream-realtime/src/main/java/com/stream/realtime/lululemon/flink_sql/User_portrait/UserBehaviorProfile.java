package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.alibaba.fastjson2.annotation.JSONField;
import com.stream.realtime.lululemon.flink_sql.User_portrait.BehaviorEvent;
import lombok.Data;

import java.text.SimpleDateFormat;
import java.util.*;

/**
 * 用户行为画像类
 */
@Data
public class UserBehaviorProfile {
    @JSONField(name = "user_id")
    private Long userId;

    @JSONField(name = "login_days")
    private Set<String> loginDays = new HashSet<>(); // 登录日期集合

    @JSONField(name = "login_time_distribution")
    private Map<String, Integer> loginTimeDistribution = new HashMap<>(); // 时间段分布

    @JSONField(name = "has_purchase")
    private Boolean hasPurchase = false; // 是否有购买行为

    @JSONField(name = "has_search")
    private Boolean hasSearch = false; // 是否有搜索行为

    @JSONField(name = "has_view")
    private Boolean hasView = false; // 是否有浏览行为

    @JSONField(name = "purchase_count")
    private Integer purchaseCount = 0; // 购买次数

    @JSONField(name = "search_count")
    private Integer searchCount = 0; // 搜索次数

    @JSONField(name = "view_count")
    private Integer viewCount = 0; // 浏览次数

    @JSONField(name = "first_login_date")
    private String firstLoginDate; // 首次登录日期

    @JSONField(name = "last_login_date")
    private String lastLoginDate; // 最后登录日期

    @JSONField(name = "total_login_days")
    private Integer totalLoginDays = 0; // 总登录天数

    @JSONField(name = "preferred_login_period")
    private String preferredLoginPeriod; // 偏好登录时段

    @JSONField(name = "update_time")
    private String updateTime; // 更新时间

    @JSONField(name = "device_brands")
    private Set<String> deviceBrands = new HashSet<>(); // 使用设备品牌

    @JSONField(name = "cities")
    private Set<String> cities = new HashSet<>(); // 登录城市

    @JSONField(name = "last_behavior_time")
    private String lastBehaviorTime; // 最后行为时间

    // 时间段定义
    private static final String[] TIME_PERIODS = {
            "凌晨(00:00-06:00)", "上午(06:00-12:00)",
            "下午(12:00-18:00)", "晚上(18:00-24:00)"
    };

    /**
     * 获取总行为次数（购买+搜索+浏览）
     */
    public int getTotalActions() {
        return purchaseCount + searchCount + viewCount;
    }

    /**
     * 根据时间戳获取时间段
     */
    public static String getTimePeriod(Long timestamp) {
        if (timestamp == null) return "未知";

        try {
            Calendar cal = Calendar.getInstance();
            cal.setTime(new Date(timestamp * 1000L));
            int hour = cal.get(Calendar.HOUR_OF_DAY);

            if (hour >= 0 && hour < 6) return TIME_PERIODS[0];
            else if (hour >= 6 && hour < 12) return TIME_PERIODS[1];
            else if (hour >= 12 && hour < 18) return TIME_PERIODS[2];
            else return TIME_PERIODS[3];
        } catch (Exception e) {
            return "未知";
        }
    }

    /**
     * 更新用户行为画像
     */
    public void updateProfile(BehaviorEvent event) {
        // 更新登录日期（所有事件都视为用户活跃）
        if (event.getEventDay() != null) {
            updateLoginDays(event.getEventDay());
        }

        // 更新时间段分布
        String timePeriod = getTimePeriod(event.getTimestamp());
        this.loginTimeDistribution.merge(timePeriod, 1, Integer::sum);

        // 更新行为标志和计数
        updateBehaviorCounts(event);

        // 更新设备品牌
        if (event.getBrand() != null && !"未知".equals(event.getBrand())) {
            this.deviceBrands.add(event.getBrand());
        }

        // 更新城市信息
        if (event.getCity() != null && !"未知".equals(event.getCity())) {
            this.cities.add(event.getCity());
        }

        // 计算偏好登录时段
        this.preferredLoginPeriod = calculatePreferredPeriod();

        // 更新最后行为时间
        this.lastBehaviorTime = formatTimestamp(event.getTimestamp());
        this.updateTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
    }

    /**
     * 更新登录日期信息
     */
    private void updateLoginDays(String eventDay) {
        this.loginDays.add(eventDay);
        this.totalLoginDays = this.loginDays.size();

        // 更新首次和最后登录日期
        if (this.firstLoginDate == null || eventDay.compareTo(this.firstLoginDate) < 0) {
            this.firstLoginDate = eventDay;
        }
        if (this.lastLoginDate == null || eventDay.compareTo(this.lastLoginDate) > 0) {
            this.lastLoginDate = eventDay;
        }
    }

    /**
     * 更新行为计数
     */
    private void updateBehaviorCounts(BehaviorEvent event) {
        switch (event.getLogType()) {
            case "purchase":
                this.hasPurchase = true;
                this.purchaseCount++;
                break;
            case "search":
                this.hasSearch = true;
                this.searchCount++;
                break;
            case "view":
                this.hasView = true;
                this.viewCount++;
                break;
            case "login":
                // 登录事件已经通过登录日期处理
                break;
        }
    }

    /**
     * 计算偏好登录时段
     */
    private String calculatePreferredPeriod() {
        if (loginTimeDistribution.isEmpty()) {
            return "未知";
        }

        return loginTimeDistribution.entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("未知");
    }

    /**
     * 格式化时间戳
     */
    private String formatTimestamp(Long timestamp) {
        if (timestamp == null) {
            return "未知时间";
        }
        try {
            // 处理秒级和时间戳
            long timestampMs = timestamp.toString().length() == 10 ? timestamp * 1000L : timestamp;
            return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(timestampMs));
        } catch (Exception e) {
            return "时间格式错误";
        }
    }

    /**
     * 获取用户活跃度等级
     */
    public String getActivityLevel() {
        if (totalLoginDays >= 10) return "高活跃";
        else if (totalLoginDays >= 5) return "中活跃";
        else if (totalLoginDays >= 1) return "低活跃";
        else return "新用户";
    }

    /**
     * 获取用户价值等级
     */
    public String getValueLevel() {
        if (hasPurchase && purchaseCount >= 3) return "高价值";
        else if (hasPurchase) return "中价值";
        else if (hasSearch || hasView) return "潜在价值";
        else return "浏览用户";
    }

    @Override
    public String toString() {
        return String.format(
                "用户ID: %d | 登录天数: %d | 购买: %s(%d次) | 搜索: %s(%d次) | 浏览: %s(%d次) | 偏好时段: %s | 总行为: %d次",
                userId, totalLoginDays, hasPurchase, purchaseCount,
                hasSearch, searchCount, hasView, viewCount, preferredLoginPeriod, getTotalActions()
        );
    }
}