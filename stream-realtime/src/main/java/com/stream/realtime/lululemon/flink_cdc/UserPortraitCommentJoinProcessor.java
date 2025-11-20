package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;

/**
 * 终极正确版：用户画像 + 评论/行为日志 基于 product_id 强关联
 * 完美适配你所有真实数据（带\n、user_id 不一致、行为日志单product_id 等）
 */
public class UserPortraitCommentJoinProcessor {

    // 广播状态1：product_id -> Set<userid>
    private static final MapStateDescriptor<String, Set<String>> PRODUCT_TO_USERIDS = new MapStateDescriptor<>(
            "product-to-userids",
            BasicTypeInfo.STRING_TYPE_INFO,
            TypeInformation.of(new TypeHint<Set<String>>() {}));

    // 广播状态2：userid -> 完整用户画像
    private static final MapStateDescriptor<String, JSONObject> USERID_TO_PORTRAIT = new MapStateDescriptor<>(
            "userid-to-portrait",
            BasicTypeInfo.STRING_TYPE_INFO,
            TypeInformation.of(new TypeHint<JSONObject>() {}));

    public static DataStream<JSONObject> process(
            SingleOutputStreamOperator<JSONObject> portraitStream,   // 用户画像流（含 product_info.product_ids 或单 product_id）
            SingleOutputStreamOperator<JSONObject> eventStream) {   // 评论流 / 行为日志流（必须含 product_id）

        // 1. 广播用户画像流
        BroadcastStream<JSONObject> broadcastPortrait = portraitStream
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(Duration.ofMinutes(60))
                                .withTimestampAssigner((e, t) -> e.getLongValue("ts") * 1000L)
                                .withIdleness(Duration.ofMinutes(10)))
                .broadcast(PRODUCT_TO_USERIDS, USERID_TO_PORTRAIT);

        // 2. 评论/行为日志流 connect 广播，进行 product_id 匹配
        return eventStream
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(Duration.ofMinutes(60))
                                .withTimestampAssigner((e, t) -> e.getLongValue("ts") * 1000L)
                                .withIdleness(Duration.ofMinutes(10)))
                .connect(broadcastPortrait)
                .process(new BroadcastProcessFunction<JSONObject, JSONObject, JSONObject>() {

                    @Override
                    public void processBroadcastElement(JSONObject portrait, Context ctx, Collector<JSONObject> out) throws Exception {
                        BroadcastState<String, Set<String>> productState = ctx.getBroadcastState(PRODUCT_TO_USERIDS);
                        BroadcastState<String, JSONObject> portraitState = ctx.getBroadcastState(USERID_TO_PORTRAIT);

                        String userid = portrait.getString("userid");
                        if (userid == null || userid.isEmpty()) return;

                        // 保存完整画像
                        portraitState.put(userid, portrait);

                        // 提取所有商品ID（支持两种格式）
                        Set<String> productIds = new HashSet<>();

                        // 1. product_info.product_ids 数组
                        if (portrait.containsKey("product_info")) {
                            JSONArray arr = portrait.getJSONObject("product_info").getJSONArray("product_ids");
                            if (arr != null) {
                                for (int i = 0; i < arr.size(); i++) {
                                    String raw = arr.getString(i);
                                    String clean = raw.replace("\n", "").replace("\r", "").trim();
                                    if (!clean.isEmpty()) productIds.add(clean);
                                }
                            }
                        }

                        // 2. 行为日志单 product_id
                        String singleId = portrait.getString("product_id");
                        if (singleId != null && !singleId.isEmpty()) {
                            String clean = singleId.replace("\n", "").replace("\r", "").trim();
                            if (!clean.isEmpty()) productIds.add(clean);
                        }

                        // 更新广播状态
                        for (String pid : productIds) {
                            productState.put(pid, new HashSet<>());
                            productState.get(pid).add(userid);
                        }
                    }

                    @Override
                    public void processElement(JSONObject event, ReadOnlyContext ctx, Collector<JSONObject> out) throws Exception {
                        String productId = event.getString("product_id");
                        if (productId == null || productId.trim().isEmpty()) return;
                        String cleanPid = productId.trim();

                        ReadOnlyBroadcastState<String, Set<String>> productState = ctx.getBroadcastState(PRODUCT_TO_USERIDS);
                        ReadOnlyBroadcastState<String, JSONObject> portraitState = ctx.getBroadcastState(USERID_TO_PORTRAIT);

                        Set<String> matchedUserids = productState.get(cleanPid);
                        if (matchedUserids == null || matchedUserids.isEmpty()) return;

                        for (String matchedUserid : matchedUserids) {
                            JSONObject portrait = portraitState.get(matchedUserid);
                            if (portrait == null) continue;

                            JSONObject result = new JSONObject();
                            result.putAll(portrait);    // 所有画像字段
                            result.putAll(event);       // 所有事件字段（评论/行为日志）

                            // 附加匹配信息 + 消费水平打标
                            enrichWithMetadata(result, matchedUserid, cleanPid);

                            out.collect(result);
                        }
                    }
                })
                .name("portrait-event-product-join")
                .uid("portrait-event-product-join");
    }

    /** 所有衍生字段加工（消费水平、标签、设备汇总等） */
    private static void enrichWithMetadata(JSONObject result, String matchedUserid, String matchedPid) {
        // 匹配信息
        result.put("matched_by", "product_id");
        result.put("matched_userid", matchedUserid);
        result.put("matched_product_id", matchedPid);

        // 消费水平打标
        double totalAmount = result.getDoubleValue("total_amount");
        if (totalAmount > 0) {
            String level = totalAmount <= 2000 ? "low" :
                    totalAmount <= 5000 ? "mid" : "high";
            result.put("consumption_level", level);
            result.put("consumption_level_desc",
                    level.equals("low") ? "低消费用户" :
                            level.equals("mid") ? "中等消费用户" : "高端消费用户");
        }

        // 设备汇总
        JSONObject dev = result.getJSONObject("device_info");
        if (dev != null) {
            String brand = dev.getString("brand");
            String plat = dev.getString("plat");
            result.put("device_summary", (brand != null ? brand : "") + " " + (plat != null ? plat : ""));
        }

        // 自动标签（可无限扩展）
        JSONArray tags = new JSONArray();
        JSONObject base = result.getJSONObject("user_base_info");
        if (base != null) {
            String gender = base.getString("gender");
            String age = base.getString("age");
            if (gender != null && age != null) tags.add(age + gender);
        }
        String productName = result.getString("product");
        if (productName != null) {
            if (productName.contains("瑜伽")) tags.add("瑜伽爱好者");
            if (productName.contains("跑步")) tags.add("跑步爱好者");
            if (productName.contains("内衣")) tags.add("运动内衣用户");
            if (productName.contains("男士")) tags.add("男性用户");
        }
        if (tags.size() > 0) result.put("user_tag", tags);
    }
}