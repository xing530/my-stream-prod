package com.stream.realtime.lululemon.flink_sql;

import lombok.Data;
import java.util.HashMap;
import java.util.Map;

/**
 * 设备统计信息
 */
@Data
public class DeviceStatistics {
    private Map<String, Integer> platformDistribution;      // 平台分布
    private Map<String, Integer> brandDistribution;         // 品牌分布
    private String mostUsedPlatform;                        // 最常用平台
    private String mostUsedDevice;                          // 最常用设备

    public DeviceStatistics() {
        this.platformDistribution = new HashMap<>();
        this.brandDistribution = new HashMap<>();
        this.mostUsedPlatform = "未知";
        this.mostUsedDevice = "未知";
    }

    // 确保返回非空Map
    public Map<String, Integer> getPlatformDistribution() {
        if (platformDistribution == null) {
            platformDistribution = new HashMap<>();
        }
        return platformDistribution;
    }

    public Map<String, Integer> getBrandDistribution() {
        if (brandDistribution == null) {
            brandDistribution = new HashMap<>();
        }
        return brandDistribution;
    }

    /**
     * 转换为JSON对象
     */
    public Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>();
        map.put("platform_distribution", platformDistribution);
        map.put("brand_distribution", brandDistribution);
        map.put("most_used_platform", mostUsedPlatform);
        map.put("most_used_device", mostUsedDevice);
        return map;
    }
}