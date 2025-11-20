package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSONObject;
import org.apache.doris.flink.lookup.Get;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

public class AsyncenrichedStreamandcomment_processed extends RichAsyncFunction<String, JSONObject> {


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void asyncInvoke(String input, ResultFuture<JSONObject> resultFuture) throws Exception {

        JSONObject object = JSONObject.parseObject(input);
        String order_id = object.getString("order_id");

//        new Get(order_id.get)
    }
}
