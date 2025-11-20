package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSONObject;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import com.stream.core.WaterMarkUtils;
import lombok.SneakyThrows;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.CoGroupFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

// 添加缺少的导入
import com.stream.realtime.lululemon.flink_cdc.MapuserImage;
import com.stream.realtime.lululemon.flink_cdc.Mapcomment;
import com.stream.realtime.lululemon.flink_cdc.AsyncHBaseLookup;
import com.stream.realtime.lululemon.flink_cdc.HandleUserProtraitLabel;
import com.stream.realtime.lululemon.flink_cdc.UserPortraitCommentJoinProcessor;

public class DBusUserProtraitLabel {

    private static final String KAFKA_TOPIC = "realtime_v3_logs";
    private static final String KAFKA_TOPIC2 = "realtime_v3_order_comment_processed";
    private static final String KAFKA_BOOTSTRAP = "172.19.2.151:9092";
    private static final String CONSUMER_GROUP = "DBusUserProtraitLabel";
    private static final String CONSUMER_GROUP2 = "order_comment_processed";
    private static final String HBASE_TABLE = "user_info_base";

    @SneakyThrows
    public static void main(String[] args) {

        // 1️⃣ Flink 流环境初始化
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        EnvironmentSettingUtils.defaultParameter(env);

        // 2️⃣ Kafka 原始流
        DataStreamSource<String> originKafka = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(
                        KAFKA_BOOTSTRAP,
                        KAFKA_TOPIC,
                        CONSUMER_GROUP,
                        OffsetsInitializer.earliest()
                ),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "kafkaSource"
        );

        // 3️⃣ Kafka 流映射为 JSONObject - 添加过滤
        SingleOutputStreamOperator<JSONObject> mapped = originKafka
                .map(new MapuserImage())
                .uid("mapper")
                .filter(data -> data != null)  // 过滤掉null数据
                .filter(data -> data.getString("userid") != null)  // 确保userid不为null
                .uid("filter-null-data");


//        mapped.print("原始数据");


        DataStreamSource<String> comment_processed = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(
                        KAFKA_BOOTSTRAP,
                        KAFKA_TOPIC2,
                        CONSUMER_GROUP2,
                        OffsetsInitializer.earliest()
                ),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "kafkaSource"
        );

        SingleOutputStreamOperator<JSONObject> commentStream = comment_processed
                .map(new Mapcomment())
                .uid("comment-preprocess");

        DataStream<JSONObject> joinedStream = UserPortraitCommentJoinProcessor.process(mapped, commentStream);

//        joinedStream.print("用户画像与评论关联数据");


        // 4️⃣ 用户画像处理
        SingleOutputStreamOperator<JSONObject> userPortraitStream = joinedStream
                .keyBy(data -> data.getString("userid"))  // 现在userid不会为null
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .aggregate(
                        HandleUserProtraitLabel.UserPortraitProcessor.getAggregateFunction(),
                        HandleUserProtraitLabel.UserPortraitProcessor.getWindowFunction()
                )
                .map(JSONObject::parseObject)
                .uid("userPortraitAggregation");

//        userPortraitStream.print("用户画像数据");

        // 5️⃣ 异步HBase查询
        SingleOutputStreamOperator<JSONObject> enrichedStream = AsyncDataStream.unorderedWait(
                userPortraitStream,
                new AsyncHBaseLookup(HBASE_TABLE),
                3000,
                TimeUnit.MILLISECONDS,
                200
        );

        enrichedStream.print(" enrichedStream ");

        // 9️⃣ 启动作业
        env.execute("用户画像实时处理作业");
    }
}



//用户画像：
//    kafka的数据：
//    {
//        "log_id": "1f3b7c74ca584a9d8d36fda1b51595ad",
//        "device": {
//        "brand": "小米",
//        "plat": "Android",
//        "platv": "11",
//        "softv": "1.0.2",
//        "uname": "user3",
//        "userkey": "key3",
//        "device": "Mi10"
//        },
//        "gis": {
//        "ip": "112.59.51.219"
//        },
//        "network": {
//        "net": "4G"
//        },
//        "opa": "opa3",
//        "log_type": "search",
//        "ts": 1761998911,
//        "product_id": "10128420228424",
//        "order_id": "414ed796e3e745a3a2559879d9b78013",
//        "user_id": "2a9bd0a2-49bb-4886-9f4d-10c2838b3113",
//        "keywords": [
//        "斜挎包",
//        "运动内衣"
//        ]
//    }
//    第一个需求是：将kafka的数据转化流式数据对user_id分组
//    第二个需求是：10秒内，对user_id进行聚合，聚合ts是用户时间当log_type等于login是登录ts是登录时间，将时间放进login_time的数组中
//    第三个需求是：在第二个需求中，添加一个device_info 字段放进去完重的brand和plat放进数组中，用户有多个不同的brand和plat放进另一个数组中，最后用一个数组包裹数组字段
//    第四个需求是：在第三个需求中，添加一个search_info字段，里面放一个json，json里面放一个对象，对象里面放一个keywords字段，里面放一个数组，数组里面放用户输入的关键字
//    第五个需求是: 流式数据和hbas做异步IO,已流式数据为主表用,打印到控制台;
//
//
//
//user_info_label {
//    "userid": "",
//            "username": "",
//            "user_base_info": {"birthday","decade","gender","zodiac_sign","weight".....}
//    "login_time" :['2025-09-12 13:24:41',........],
//    "consumption_level": "high & midia & lower",
//            "device_info": {},
//    "search_info": {},
//    "category_info": {},
//    "shoping_gender": {
//        "gender":"",
//                "shoping_id": []
//    },
//    "is_check_sensitive_comment" : "0 & 1",
//            "sensitive_word": [
//    {"trigger_time":"","trigger_word": "", "orderid":""},
//    {},
//    {}
//    ],
//    "ds":"",
//            "ts":""
//}