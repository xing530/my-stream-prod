package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.alibaba.fastjson2.annotation.JSONField;
import lombok.Data;

import java.util.List;

/**
 * 用户行为事件类
 */
@Data
public class BehaviorEvent {
    @JSONField(name = "user_id")
    private Long userId;

    @JSONField(name = "log_type")
    private String logType; // login, purchase, search, view

    @JSONField(name = "timestamp")
    private Long timestamp;

    @JSONField(name = "event_day")
    private String eventDay;

    private String brand; // 设备品牌
    private String city;  // 城市

    @JSONField(name = "product_id")
    private String productId;

    @JSONField(name = "order_id")
    private String orderId;

    private List<String> keywords;

    /**
     * 判断是否为登录事件
     */
    public boolean isLoginEvent() {
        return "login".equals(logType);
    }

    /**
     * 判断是否为购买事件
     */
    public boolean isPurchaseEvent() {
        return "purchase".equals(logType);
    }

    /**
     * 判断是否为搜索事件
     */
    public boolean isSearchEvent() {
        return "search".equals(logType);
    }

    /**
     * 判断是否为浏览事件
     */
    public boolean isViewEvent() {
        return "view".equals(logType);
    }
}