package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.MapFunction;

public class MapuserImage implements MapFunction<String, JSONObject> {

    @Override
    public JSONObject map(String value) throws Exception {
        try {
            JSONObject obj = JSON.parseObject(value);
            JSONObject result = new JSONObject();

            // 基础字段 - 添加 null 检查
            String userId = obj.getString("user_id");
            if (userId == null) {
                // 如果user_id为null，使用默认值或跳过
                System.err.println("Warning: user_id is null in record: " + obj.getString("log_id"));
                return null; // 返回null，后续过滤掉
            }

            result.put("userid", userId);
            result.put("ts", obj.getLong("ts"));
            result.put("log_type", obj.getString("log_type"));
            
            // 添加product_id字段
            result.put("product_id", obj.getString("product_id"));

            // 设备信息
            JSONObject device = obj.getJSONObject("device");
            if (device != null) {
                JSONObject deviceInfo = new JSONObject();
                deviceInfo.put("brand", device.getString("brand"));
                deviceInfo.put("plat", device.getString("plat"));
                result.put("device_info", deviceInfo);
            } else {
                result.put("device_info", new JSONObject());
            }

            // 搜索关键词
            JSONArray keywords = obj.getJSONArray("keywords");
            if (keywords != null && !keywords.isEmpty()) {
                result.put("keywords", keywords);
            } else {
                result.put("keywords", new JSONArray());
            }

            // 其他字段
            result.put("log_id", obj.getString("log_id"));
            result.put("order_id", obj.getString("order_id"));
            result.put("network", obj.getJSONObject("network"));
            result.put("gis", obj.getJSONObject("gis"));
            result.put("opa", obj.getString("opa"));

            return result;
        } catch (Exception e) {
            System.err.println("Error parsing JSON: " + value);
            e.printStackTrace();
            return null; // 解析错误时返回null
        }
    }
}

//{
//        "log_id": "1055bb4d97664488b394f699857f5b9f",
//        "device": {
//        "brand": "vivo",
//        "plat": "Android",
//        "platv": "11",
//        "softv": "1.0.4",
//        "uname": "user5",
//        "userkey": "key5",
//        "device": "X50"
//        },
//        "gis": {
//        "ip": "111.59.190.119"
//        },
//        "network": {
//        "net": "5G"
//        },
//        "opa": "opa5",
//        "log_type": "product_detail",
//        "ts": 1761930751,
//        "product_id": "10128413957179",
//        "order_id": "93f8e7fa38514b90a83fa9d9f521fc08",
//        "user_id": 37
//        }