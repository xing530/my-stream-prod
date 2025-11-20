package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.alibaba.fastjson2.JSONObject;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 用户画像分析结果 - 优化版（用于报表）
 */
public class UserProfile {
    private String userId;
    private Set<String> loginDates; // 登录日期集合
    private boolean hasPurchaseBehavior; // 是否有购买行为
    private boolean hasSearchBehavior; // 是否有搜索行为
    private boolean hasBrowseBehavior; // 是否有浏览行为
    private Map<String, Integer> loginTimeDistribution; // 登录时间段分布
    private LocalDateTime firstLoginTime; // 首次登录时间
    private LocalDateTime lastLoginTime; // 最后登录时间
    private int totalLoginCount; // 总登录次数

    // 新增字段 - 用于报表分析
    private int purchaseCount; // 购买次数
    private int searchCount; // 搜索次数
    private int browseCount; // 浏览次数
    private double activeScore; // 活跃度评分
    private String userLevel; // 用户等级
    private List<String> behaviorSequence; // 行为序列
    private Map<String, Object> reportMetrics; // 报表指标

    public UserProfile() {
        this.loginDates = new HashSet<>();
        this.loginTimeDistribution = new HashMap<>();
        this.behaviorSequence = new ArrayList<>();
        this.reportMetrics = new HashMap<>();
        initializeTimeDistribution();
    }

    public UserProfile(String userId) {
        this();
        this.userId = userId;
    }

    private void initializeTimeDistribution() {
        String[] timeSlots = {"凌晨(0-6)", "上午(6-12)", "下午(12-18)", "晚上(18-24)"};
        for (String slot : timeSlots) {
            loginTimeDistribution.put(slot, 0);
        }
    }

    /**
     * 添加登录事件
     */
    public void addLoginEvent(LocalDateTime loginTime, String eventType) {
        // 添加登录日期
        String date = loginTime.toLocalDate().toString();
        loginDates.add(date);

        // 更新登录时间
        if (firstLoginTime == null || loginTime.isBefore(firstLoginTime)) {
            firstLoginTime = loginTime;
        }
        if (lastLoginTime == null || loginTime.isAfter(lastLoginTime)) {
            lastLoginTime = loginTime;
        }

        totalLoginCount++;

        // 分析时间段
        analyzeTimeSlot(loginTime);

        // 分析行为类型
        analyzeBehaviorType(eventType);

        // 记录行为序列
        behaviorSequence.add(eventType + "_" + loginTime.format(java.time.format.DateTimeFormatter.ofPattern("HH:mm")));

        // 更新活跃度评分
        updateActiveScore();

        // 更新用户等级
        updateUserLevel();
    }

    private void analyzeTimeSlot(LocalDateTime loginTime) {
        LocalTime time = loginTime.toLocalTime();
        int hour = time.getHour();

        String timeSlot;
        if (hour >= 0 && hour < 6) {
            timeSlot = "凌晨(0-6)";
        } else if (hour >= 6 && hour < 12) {
            timeSlot = "上午(6-12)";
        } else if (hour >= 12 && hour < 18) {
            timeSlot = "下午(12-18)";
        } else {
            timeSlot = "晚上(18-24)";
        }

        loginTimeDistribution.put(timeSlot, loginTimeDistribution.get(timeSlot) + 1);
    }

    private void analyzeBehaviorType(String eventType) {
        switch (eventType) {
            case "purchase":
                hasPurchaseBehavior = true;
                purchaseCount++;
                break;
            case "search":
                hasSearchBehavior = true;
                searchCount++;
                break;
            case "browse":
                hasBrowseBehavior = true;
                browseCount++;
                break;
        }
    }

    /**
     * 更新活跃度评分 (0-100分)
     */
    private void updateActiveScore() {
        double score = 0.0;

        // 登录天数权重: 40%
        score += Math.min(getLoginDays() * 10, 40);

        // 总登录次数权重: 30%
        score += Math.min(totalLoginCount * 0.5, 30);

        // 行为多样性权重: 30%
        int behaviorTypes = 0;
        if (hasPurchaseBehavior) behaviorTypes++;
        if (hasSearchBehavior) behaviorTypes++;
        if (hasBrowseBehavior) behaviorTypes++;
        score += behaviorTypes * 10;

        this.activeScore = Math.min(score, 100);
    }

    /**
     * 更新用户等级
     */
    private void updateUserLevel() {
        if (activeScore >= 80) {
            userLevel = "高价值用户";
        } else if (activeScore >= 50) {
            userLevel = "活跃用户";
        } else if (activeScore >= 20) {
            userLevel = "普通用户";
        } else {
            userLevel = "新用户";
        }
    }

    /**
     * 获取报表指标
     */
    public Map<String, Object> getReportMetrics() {
        reportMetrics.clear();
        reportMetrics.put("user_id", userId);
        reportMetrics.put("login_days", getLoginDays());
        reportMetrics.put("total_login_count", totalLoginCount);
        reportMetrics.put("purchase_count", purchaseCount);
        reportMetrics.put("search_count", searchCount);
        reportMetrics.put("browse_count", browseCount);
        reportMetrics.put("active_score", activeScore);
        reportMetrics.put("user_level", userLevel);
        reportMetrics.put("has_purchase", hasPurchaseBehavior);
        reportMetrics.put("has_search", hasSearchBehavior);
        reportMetrics.put("has_browse", hasBrowseBehavior);
        reportMetrics.put("first_login_date", firstLoginTime != null ? firstLoginTime.toLocalDate().toString() : null);
        reportMetrics.put("last_login_date", lastLoginTime != null ? lastLoginTime.toLocalDate().toString() : null);
        reportMetrics.put("main_login_period", getMainLoginTimeSlot());
        reportMetrics.put("update_time", LocalDateTime.now());

        // 时间段分布
        reportMetrics.putAll(loginTimeDistribution);

        return reportMetrics;
    }

    public int getLoginDays() {
        return loginDates.size();
    }

    public List<String> getSortedLoginDates() {
        return loginDates.stream()
                .sorted()
                .collect(Collectors.toList());
    }

    public String getMainLoginTimeSlot() {
        return loginTimeDistribution.entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("未知");
    }

    /**
     * 生成详细报告
     */
    public String getDetailedReport() {
        StringBuilder report = new StringBuilder();
        report.append("\n========== 用户画像分析报告 ==========\n");
        report.append("用户ID: ").append(userId).append("\n");
        report.append("用户等级: ").append(userLevel).append("\n");
        report.append("活跃度评分: ").append(String.format("%.1f", activeScore)).append("分\n");
        report.append("登录天数: ").append(getLoginDays()).append("天\n");
        report.append("登录日期: ").append(getSortedLoginDates()).append("\n");
        report.append("总登录次数: ").append(totalLoginCount).append("次\n");
        report.append("首次登录: ").append(firstLoginTime).append("\n");
        report.append("最后登录: ").append(lastLoginTime).append("\n");
        report.append("行为分析:\n");
        report.append("  - 购买行为: ").append(hasPurchaseBehavior ? "有(" + purchaseCount + "次)" : "无").append("\n");
        report.append("  - 搜索行为: ").append(hasSearchBehavior ? "有(" + searchCount + "次)" : "无").append("\n");
        report.append("  - 浏览行为: ").append(hasBrowseBehavior ? "有(" + browseCount + "次)" : "无").append("\n");
        report.append("登录时间段分布:\n");
        loginTimeDistribution.forEach((slot, count) ->
                report.append("  - ").append(slot).append(": ").append(count).append("次\n"));
        report.append("主要登录时段: ").append(getMainLoginTimeSlot()).append("\n");
        report.append("====================================\n");
        return report.toString();
    }

    /**
     * 转换为ES JSON格式 - 优化版
     */
    public JSONObject toESJson() {
        JSONObject json = new JSONObject();

        // 基础信息
        json.put("user_id", userId);
        json.put("user_level", userLevel);
        json.put("active_score", activeScore);

        // 登录信息
        json.put("login_days", getLoginDays());
        json.put("login_dates", getSortedLoginDates());
        json.put("total_login_count", totalLoginCount);
        json.put("first_login_time", firstLoginTime);
        json.put("last_login_time", lastLoginTime);

        // 行为统计
        json.put("has_purchase_behavior", hasPurchaseBehavior);
        json.put("has_search_behavior", hasSearchBehavior);
        json.put("has_browse_behavior", hasBrowseBehavior);
        json.put("purchase_count", purchaseCount);
        json.put("search_count", searchCount);
        json.put("browse_count", browseCount);

        // 时间段分析
        json.put("login_time_distribution", loginTimeDistribution);
        json.put("main_login_time_slot", getMainLoginTimeSlot());

        // 报表指标
        json.put("report_metrics", getReportMetrics());

        // 时间戳
        json.put("update_time", LocalDateTime.now());
        json.put("process_timestamp", System.currentTimeMillis());

        return json;
    }

    // Getter and Setter methods
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    public Set<String> getLoginDates() { return loginDates; }
    public void setLoginDates(Set<String> loginDates) { this.loginDates = loginDates; }
    public boolean isHasPurchaseBehavior() { return hasPurchaseBehavior; }
    public void setHasPurchaseBehavior(boolean hasPurchaseBehavior) { this.hasPurchaseBehavior = hasPurchaseBehavior; }
    public boolean isHasSearchBehavior() { return hasSearchBehavior; }
    public void setHasSearchBehavior(boolean hasSearchBehavior) { this.hasSearchBehavior = hasSearchBehavior; }
    public boolean isHasBrowseBehavior() { return hasBrowseBehavior; }
    public void setHasBrowseBehavior(boolean hasBrowseBehavior) { this.hasBrowseBehavior = hasBrowseBehavior; }
    public Map<String, Integer> getLoginTimeDistribution() { return loginTimeDistribution; }
    public void setLoginTimeDistribution(Map<String, Integer> loginTimeDistribution) { this.loginTimeDistribution = loginTimeDistribution; }
    public LocalDateTime getFirstLoginTime() { return firstLoginTime; }
    public void setFirstLoginTime(LocalDateTime firstLoginTime) { this.firstLoginTime = firstLoginTime; }
    public LocalDateTime getLastLoginTime() { return lastLoginTime; }
    public void setLastLoginTime(LocalDateTime lastLoginTime) { this.lastLoginTime = lastLoginTime; }
    public int getTotalLoginCount() { return totalLoginCount; }
    public void setTotalLoginCount(int totalLoginCount) { this.totalLoginCount = totalLoginCount; }
    public int getPurchaseCount() { return purchaseCount; }
    public void setPurchaseCount(int purchaseCount) { this.purchaseCount = purchaseCount; }
    public int getSearchCount() { return searchCount; }
    public void setSearchCount(int searchCount) { this.searchCount = searchCount; }
    public int getBrowseCount() { return browseCount; }
    public void setBrowseCount(int browseCount) { this.browseCount = browseCount; }
    public double getActiveScore() { return activeScore; }
    public void setActiveScore(double activeScore) { this.activeScore = activeScore; }
    public String getUserLevel() { return userLevel; }
    public void setUserLevel(String userLevel) { this.userLevel = userLevel; }
}