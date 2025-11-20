//package com.stream.realtime.lululemon.flink_cdc.example;
//
//import com.alibaba.fastjson.JSONObject;
//import com.stream.realtime.lululemon.flink_cdc.HandleUserProtraitLabel.LoginTimeAggregateFunction;
//
//import java.util.List;
//
///**
// * 登录时间聚合功能示例
// * 展示如何使用LoginTimeAggregateFunction收集用户登录时间
// */
//public class LoginTimeAggregationExample {
//
//    public static void main(String[] args) {
//        // 创建聚合函数实例
//        LoginTimeAggregateFunction aggregateFunction = new LoginTimeAggregateFunction();
//
//        // 创建累加器
//        List<Long> accumulator = aggregateFunction.createAccumulator();
//
//        // 模拟用户多次登录的数据
//        JSONObject login1 = new JSONObject();
//        login1.put("user_id", "user_001");
//        login1.put("login_time", 1625097600000L); // 2021-07-01 00:00:00
//        login1.put("device", "mobile");
//
//        JSONObject login2 = new JSONObject();
//        login2.put("user_id", "user_001");
//        login2.put("login_time", 1625184000000L); // 2021-07-02 00:00:00
//        login2.put("device", "desktop");
//
//        JSONObject login3 = new JSONObject();
//        login3.put("user_id", "user_001");
//        login3.put("login_time", 1625270400000L); // 2021-07-03 00:00:00
//        login3.put("device", "tablet");
//
//        // 将登录记录添加到累加器
//        aggregateFunction.add(login1, accumulator);
//        aggregateFunction.add(login2, accumulator);
//        aggregateFunction.add(login3, accumulator);
//
//        // 获取结果
//        List<Long> result = aggregateFunction.getResult(accumulator);
//
//        // 打印结果
//        System.out.println("用户 user_001 的所有登录时间:");
//        for (Long loginTime : result) {
//            System.out.println("- " + loginTime);
//        }
//
//        // 模拟另一个累加器（比如另一个窗口或另一个用户）
//        List<Long> accumulator2 = aggregateFunction.createAccumulator();
//
//        JSONObject login4 = new JSONObject();
//        login4.put("user_id", "user_001");
//        login4.put("login_time", 1625356800000L); // 2021-07-04 00:00:00
//        login4.put("device", "mobile");
//
//        aggregateFunction.add(login4, accumulator2);
//
//        // 合并两个累加器
//        List<Long> merged = aggregateFunction.merge(accumulator, accumulator2);
//
//        System.out.println("\n合并后的登录时间:");
//        for (Long loginTime : merged) {
//            System.out.println("- " + loginTime);
//        }
//    }
//}