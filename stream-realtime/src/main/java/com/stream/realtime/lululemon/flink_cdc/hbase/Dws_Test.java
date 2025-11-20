//package com.bw.dws;
//
//import com.alibaba.fastjson.JSONObject;
//import com.bw.utils.MyKafkaUtil;
//import com.bw.utils.hb_utils.AsyncDatabaseRequest;
//import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
//import org.apache.flink.api.common.eventtime.WatermarkStrategy;
//import org.apache.flink.api.common.functions.MapFunction;
//import org.apache.flink.streaming.api.datastream.AsyncDataStream;
//import org.apache.flink.streaming.api.datastream.DataStreamSource;
//import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
//import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
//import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction;
//import org.apache.flink.streaming.api.windowing.time.Time;
//import org.apache.flink.util.Collector;
//
//import java.time.Duration;
//import java.util.concurrent.TimeUnit;
//
//public class Dws_Test {
//    public static void main(String[] args) throws Exception {
//        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//        env.setParallelism(1);
//        DataStreamSource<String> Oids = env.addSource(MyKafkaUtil.getFlinkKafkaConsumer("edu_dwd_order_info", "dwd_xxx"));
//        DataStreamSource<String> Odds = env.addSource(MyKafkaUtil.getFlinkKafkaConsumer("edu_dwd_order_detail", "dwd_xx"));
//        SingleOutputStreamOperator<JSONObject> Oidss = Oids.map(new MapFunction<String, JSONObject>() {
//            @Override
//            public JSONObject map(String s) throws Exception {
//                return JSONObject.parseObject(s);
//            }
//        });
//        SingleOutputStreamOperator<JSONObject> Oddss = Odds.map(new MapFunction<String, JSONObject>() {
//            @Override
//            public JSONObject map(String s) throws Exception {
//                return JSONObject.parseObject(s);
//            }
//        });
////        Oidss.print();
////        Oddss.print();
//        SingleOutputStreamOperator<JSONObject> oiy = Oidss.assignTimestampsAndWatermarks(WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(Duration.ZERO)
//                .withTimestampAssigner(new SerializableTimestampAssigner<JSONObject>() {
//                    @Override
//                    public long extractTimestamp(JSONObject jsonObject, long l) {
//                        return jsonObject.getLongValue("create_time");
//                    }
//                }));
//        SingleOutputStreamOperator<JSONObject> odr = Oddss.assignTimestampsAndWatermarks(WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(Duration.ofSeconds(2))
//                .withTimestampAssigner(new SerializableTimestampAssigner<JSONObject>() {
//                    @Override
//                    public long extractTimestamp(JSONObject jsonObject, long l) {
//                        return jsonObject.getLongValue("create_time");
//                    }
//                }));
////        oiy.print();
////        odr.print();
//// 1）新建Flink程序，读取edu_dwd_order_info和edu_dwd_order_detail主题中数据使用双流join关联两个流（5分）
//        SingleOutputStreamOperator<JSONObject> processHb = oiy.keyBy(a -> a.getString("id"))
//                .intervalJoin(odr.keyBy(a -> a.getString("order_id")))
//                .between(Time.seconds(-10), Time.seconds(10))
//                .process(new ProcessJoinFunction<JSONObject, JSONObject, JSONObject>() {
//                    @Override
//                    public void processElement(JSONObject left,
////                                               JSONObject reght,
//                                               ProcessJoinFunction<JSONObject, JSONObject, JSONObject>.Context ctx,
//                                               Collector<JSONObject> out) throws Exception {
//                        String user_id = reght.getString("user_id");
//                        String final_amount = reght.getString("final_amount");
//                        String course_id = reght.getString("course_id");
//                        String course_name = reght.getString("course_name");
//                        left.put("user_id", user_id);
//                        left.put("final_amount", final_amount);
//                        left.put("course_id", course_id);
//                        left.put("course_name", course_name);
//                        out.collect(left);
//                    }
//                });
//        processHb.print();
//        SingleOutputStreamOperator<JSONObject> processHb = oiy.keyBy(a -> a.getString("id"))
//                .intervalJoin(odr.keyBy(a -> a.getString("order_id")))
//                .between(Time.seconds(-10), Time.seconds(10))
//                .process(new ProcessJoinFunction<JSONObject, JSONObject, JSONObject>() {
//                    @Override
//                    public void processElement(JSONObject left, JSONObject regiht,
//                                               ProcessJoinFunction<JSONObject, JSONObject, JSONObject>.Context ctx,
//                                               Collector<JSONObject> out) throws Exception {
//                        String user_id = regiht.getString("user_id");
//                        left.put("user_id", user_id);
//                        out.collect(left);
//                    }
//                });
////2)读取hbase维度表数据，用关联好的流使用异步io关联维度数据，形成宽表写入kafka的edu_dws_order_wide中（5分）
////        SingleOutputStreamOperator<JSONObject> ybio = AsyncDataStream.unorderedWait(processHb, new AsyncDatabaseRequest<JSONObject>("course_info") {
////            @Override
////            public String getKey(JSONObject input) {
////                return input.getString("course_id");
////            }
////
////            @Override
////            public void join(JSONObject input, JSONObject dimInfo) {
////                String teacher = dimInfo.getString("teacher");
////                input.put("teacher", teacher);
////            }
////        }, 100, TimeUnit.SECONDS);
//        SingleOutputStreamOperator<JSONObject> ybio = AsyncDataStream.unorderedWait(processHb, new AsyncDatabaseRequest<JSONObject>("course_info") {
//            @Override
//            public String getKey(JSONObject input) {
//                return input.getString("course_id");
//            }
//
//            @Override
//            public void join(JSONObject input, JSONObject dimInfo) {
//                String teacher = dimInfo.getString("teacher");
//                input.put("teacher", teacher);
//            }
//        }, 100, TimeUnit.SECONDS);
////        ybio.print();
//        ybio.map(a->a.toString()).addSink(MyKafkaUtil.getFlinkKafkaProducer("edu_dws_order_wide","dwd_yb"));
//        env.execute();
//    }
//}
