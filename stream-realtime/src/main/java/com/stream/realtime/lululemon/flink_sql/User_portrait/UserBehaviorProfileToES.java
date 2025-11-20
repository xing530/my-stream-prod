package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stream.core.ConfigUtils;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import com.stream.core.WaterMarkUtils;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import javax.lang.model.SourceVersion;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;

/**
 * 用户行为画像分析 - 输出到Elasticsearch
 */
@Slf4j
public class UserBehaviorProfileToES {

    private static final String KAFKA_BOOTSTRAP_SERVERS = ConfigUtils.getString("kafka.bootstrap.servers");
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";
    private static final String KAFKA_CONSUMER_GROUP = "flink-user-profile-es-v1";
    private static final SimpleDateFormat DATE_FORMAT = new SimpleDateFormat("yyyy-MM-dd");

    @SneakyThrows
    public static void main(String[] args) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        EnvironmentSettingUtils.defaultParameter(env);
        env.setParallelism(2);

        log.info("=== 启动用户行为画像分析作业 ===");
        log.info("Kafka: {} | Topic: {}", KAFKA_BOOTSTRAP_SERVERS, KAFKA_LOG_TOPIC);

        // Kafka 数据源
        DataStreamSource<String> kafkaSource = env.fromSource(
                KafkaUtils.buildKafkaSource(KAFKA_BOOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, KAFKA_CONSUMER_GROUP, OffsetsInitializer.latest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "kafka_user_behavior_source"
        );

        // 解析行为事件
        SingleOutputStreamOperator<BehaviorEvent> behaviorStream = kafkaSource
                .map(UserBehaviorProfileToES::parseBehaviorEvent)
                .filter(event -> event != null && event.getUserId() != null && event.getLogType() != null)
                .name("behavior-event-parser");

        // 用户画像聚合
        SingleOutputStreamOperator<UserBehaviorProfile> profileStream = behaviorStream
                .keyBy(BehaviorEvent::getUserId)
                .process(new UserProfileAggregator())
                .name("user-profile-aggregator");

        // 控制台输出（调试）
        profileStream
                .map(profile -> {
                    log.info("🎯 用户画像更新: user_id={}, 登录天数={}, 购买次数={}, 搜索次数={}, 浏览次数={}, 总行为={}",
                            profile.getUserId(),
                            profile.getTotalLoginDays(),
                            profile.getPurchaseCount(),
                            profile.getSearchCount(),
                            profile.getViewCount(),
                            profile.getTotalActions());
                    return profile;
                })
                .print().name("profile-console-output");

        env.execute("User Behavior Profile Analysis");
    }

    /**
     * 解析行为事件
     */
    private static BehaviorEvent parseBehaviorEvent(String jsonStr) {
        try {
            JSONObject json = JSON.parseObject(jsonStr);
            BehaviorEvent event = new BehaviorEvent();

            // 基础字段
            event.setUserId(json.getLong("user_id"));
            event.setLogType(json.getString("log_type"));
            event.setTimestamp(json.getLong("ts"));

            // 日期处理
            Long timestamp = json.getLong("ts");
            if (timestamp != null) {
                Date date = new Date(timestamp * 1000L);
                event.setEventDay(DATE_FORMAT.format(date));
            }

            // 设备信息
            JSONObject device = json.getJSONObject("device");
            if (device != null) {
                event.setBrand(device.getString("brand"));
            } else {
                event.setBrand("未知");
            }

            // 业务数据
            event.setProductId(json.getString("product_id"));
            event.setOrderId(json.getString("order_id"));

            // 搜索关键词
            if (event.isSearchEvent() && json.containsKey("keywords")) {
                try {
                    List<String> keywords = json.getJSONArray("keywords").toList(String.class);
                    event.setKeywords(keywords);
                } catch (Exception e) {
                    log.debug("解析搜索关键词失败: {}", e.getMessage());
                }
            }

            log.debug("✅ 解析成功: user_id={}, type={}, date={}",
                    event.getUserId(), event.getLogType(), event.getEventDay());
            return event;

        } catch (Exception e) {
            log.error("❌ 解析行为事件失败: {}, json: {}", e.getMessage(),
                    jsonStr.length() > 200 ? jsonStr.substring(0, 200) + "..." : jsonStr);
            return null;
        }
    }

    /**
     * 用户画像聚合器
     */
    public static class UserProfileAggregator extends KeyedProcessFunction<Long, BehaviorEvent, UserBehaviorProfile> {
        private transient ValueState<UserBehaviorProfile> profileState;

        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<UserBehaviorProfile> profileDescriptor =
                    new ValueStateDescriptor<>("user-profile-state", UserBehaviorProfile.class);
            profileState = getRuntimeContext().getState(profileDescriptor);
        }

        @Override
        public void processElement(BehaviorEvent event, Context ctx, Collector<UserBehaviorProfile> out) throws Exception {
            UserBehaviorProfile currentProfile = profileState.value();

            if (currentProfile == null) {
                currentProfile = new UserBehaviorProfile();
                currentProfile.setUserId(event.getUserId());
                log.info("🆕 创建新用户画像: user_id={}", event.getUserId());
            }

            // 更新用户画像
            currentProfile.updateProfile(event);

            // 保存状态并输出
            profileState.update(currentProfile);
            out.collect(currentProfile);

            log.info("📈 用户行为: user_id={}, type={}, 总行为={}",
                    event.getUserId(), event.getLogType(), currentProfile.getTotalActions());
        }
    }
}