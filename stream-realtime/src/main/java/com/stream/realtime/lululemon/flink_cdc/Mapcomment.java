package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.MapFunction;

public class Mapcomment implements MapFunction<String, JSONObject> {
    @Override
    public JSONObject map(String value) throws Exception {
        JSONObject object = JSONObject.parseObject(value);
        return object;
    }
}
