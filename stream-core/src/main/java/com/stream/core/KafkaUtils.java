package com.stream.core;

import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * Kafka工具类
 *
 * 提供Kafka相关的常用操作，包括：
 * 1. 构建Kafka生产者和消费者配置
 * 2. 创建Flink Kafka Source和Sink
 * 3. Kafka主题管理（创建、删除、检查存在性）
 * 4. 直接发送消息到Kafka
 *
 * @author hjx
 * @version 1.0.0
 * @since 2021/8/11
 */
public final class KafkaUtils {

    private static final Logger logger = LoggerFactory.getLogger(KafkaUtils.class);

    /**
     * 构建基于字符串序列化的Kafka消费者属性
     *
     * @param groupId 消费者组ID
     * @return 配置好的Properties对象
     *
     * 使用示例：
     * Properties props = KafkaUtils.buildPropsStringDeserializer("test-group");
     * FlinkKafkaConsumer<String> consumer = new FlinkKafkaConsumer<>("topic", new SimpleStringSchema(), props);
     */
    public static Properties buildPropsStringDeserializer(String groupId) {
        final Properties props = new Properties();
        props.setProperty("bootstrap.servers", ConfigUtils.getString("bootstrap.servers"));
        System.err.println(ConfigUtils.getString("bootstrap.servers"));
        props.setProperty("group.id", groupId);
        props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("auto.offset.reset", "earliest");
        return props;
    }

    /**
     * 获取Kafka消费者配置属性
     *
     * @param server Kafka服务器地址，多个用逗号分隔
     * @param groupId 消费者组ID
     * @param offset 偏移量重置策略："earliest", "latest", "none"
     * @return 配置好的Properties对象
     *
     * 使用示例：
     * Properties props = KafkaUtils.getKafkaConsumerProperties("localhost:9092", "group1", "earliest");
     */
    public static Properties getKafkaConsumerProperties(String server, String groupId, String offset){
        Properties prop = new Properties();
        prop.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, server);
        prop.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        prop.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offset);
        prop.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        prop.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return prop;
    }

    /**
     * 构建Kafka生产者配置
     *
     * @return 配置好的Properties对象
     *
     * 使用示例：
     * Properties props = KafkaUtils.buildPropsByProducer();
     * KafkaProducer<String, String> producer = new KafkaProducer<>(props);
     */
    public static Properties buildPropsByProducer() {
        final Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ConfigUtils.getString("kafka.bootstrap.servers"));
        props.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty("max.request.size", "10485760"); // 10MB
        return props;
    }

    /**
     * 将JSON对象列表发送到Kafka主题
     *
     * @param topicName Kafka主题名称
     * @param jsonObjectArrayList 要发送的JSON对象列表
     *
     * 使用示例：
     * ArrayList<JSONObject> dataList = new ArrayList<>();
     * dataList.add(new JSONObject().put("key", "value"));
     * KafkaUtils.sinkJson2KafkaMessage("test-topic", dataList);
     */
    public static void sinkJson2KafkaMessage(String topicName, ArrayList<JSONObject> jsonObjectArrayList){
        Properties properties = buildPropsByProducer();
        try(KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            for (JSONObject jsonObject : jsonObjectArrayList) {
                producer.send(new ProducerRecord<>(topicName, jsonObject.toString()));
            }
            System.out.println("数据已成功发送到Kafka主题: " + topicName);
        }catch (Exception e){
            e.printStackTrace();
            System.out.println("发送数据到Kafka主题时出现错误");
        }
    }

    /**
     * 构建Flink Kafka Source（字符串类型）
     *
     * @param bootServerList Kafka服务器地址列表，多个用逗号分隔
     * @param kafkaTopic 要消费的Kafka主题
     * @param group 消费者组ID
     * @param offset 偏移量初始化策略
     * @return 配置好的KafkaSource对象
     *
     * 使用示例：
     * KafkaSource<String> source = KafkaUtils.buildKafkaSource(
     *     "localhost:9092",
     *     "test-topic",
     *     "flink-group",
     *     OffsetsInitializer.earliest()
     * );
     * DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");
     */
    public static KafkaSource<String> buildKafkaSource(String bootServerList, String kafkaTopic, String group, OffsetsInitializer offset){
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootServerList)
                .setTopics(kafkaTopic)
                .setGroupId(group)
                .setStartingOffsets(offset)
                .setValueOnlyDeserializer(new SimpleStringSchema())
                // 自动发现分区变化，每10秒检查一次
                .setProperty("flink.partition-discovery.interval-millis", String.valueOf(10 * 1000))
                .build();
    }

    /**
     * 构建安全的Flink Kafka Source（使用自定义反序列化器）
     *
     * @param bootServerList Kafka服务器地址列表
     * @param kafkaTopic 要消费的Kafka主题
     * @param group 消费者组ID
     * @param offset 偏移量初始化策略
     * @return 配置好的KafkaSource对象
     *
     * 说明：使用自定义的SafeStringDeserializationSchema，提供更好的异常处理
     */
    public static KafkaSource<String> buildKafkaSecureSource(String bootServerList, String kafkaTopic, String group, OffsetsInitializer offset){
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootServerList)
                .setTopics(kafkaTopic)
                .setGroupId(group)
                .setStartingOffsets(offset)
                .setValueOnlyDeserializer(new SafeStringDeserializationSchema())
                // 自动发现分区变化，每10秒检查一次
                .setProperty("flink.partition-discovery.interval-millis", String.valueOf(10 * 1000))
                .build();
    }

    /**
     * 构建Flink Kafka Sink
     *
     * @param bootServerList Kafka服务器地址列表
     * @param kafkaTopic 目标Kafka主题
     * @return 配置好的KafkaSink对象
     *
     * 使用示例：
     * KafkaSink<String> sink = KafkaUtils.buildKafkaSink("localhost:9092", "output-topic");
     * stream.sinkTo(sink);
     *
     * 特性：
     * - 启用幂等性（exactly-once语义）
     * - 重试次数无限
     * - ACK模式为all
     */
    public static KafkaSink<String> buildKafkaSink(String bootServerList, String kafkaTopic) {
        Properties producerProperties = new Properties();
        producerProperties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootServerList);
        producerProperties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.setProperty(ProducerConfig.RETRIES_CONFIG, String.valueOf(Integer.MAX_VALUE));
        producerProperties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        producerProperties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());
        producerProperties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());

        System.err.println("Kafka Producer配置参数：");
        producerProperties.forEach((key, value) -> System.out.println(key + " = " + value));

        return KafkaSink.<String>builder()
                .setBootstrapServers(bootServerList)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(kafkaTopic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setKafkaProducerConfig(producerProperties)
                .build();
    }

    /**
     * 构建Flink Kafka Sink（使用原始配置方式）
     *
     * @param bootServerList Kafka服务器地址列表
     * @param kafkaTopic 目标Kafka主题
     * @return 配置好的KafkaSink对象
     *
     * 说明：使用原始的属性配置方式，兼容性更好
     */
    public static KafkaSink<String> buildKafkaSinkOrigin(String bootServerList, String kafkaTopic) {
        Properties producerProperties = new Properties();
        producerProperties.setProperty("bootstrap.servers", bootServerList);
        producerProperties.setProperty("acks", "all");
        producerProperties.setProperty("retries", String.valueOf(Integer.MAX_VALUE));
        producerProperties.setProperty("enable.idempotence", "true");

        System.err.println("Kafka Producer配置参数：");
        producerProperties.forEach((key, value) -> System.out.println(key + " = " + value));

        return KafkaSink.<String>builder()
                .setBootstrapServers(bootServerList)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(kafkaTopic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setKafkaProducerConfig(producerProperties)
                .build();
    }

    /**
     * 安全的字符串反序列化Schema
     *
     * 提供更好的空值处理和异常处理
     */
    public static class SafeStringDeserializationSchema implements DeserializationSchema<String> {

        @Override
        public String deserialize(byte[] message) throws IOException {
            if (message == null) {
                return null;
            }
            return new String(message);
        }

        @Override
        public boolean isEndOfStream(String nextElement) {
            return false;
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    /**
     * 检查Kafka主题是否存在
     *
     * @param bootStrapServer Kafka服务器地址
     * @param kafkaTopicName 要检查的主题名称
     * @return 如果主题存在返回true，否则返回false
     *
     * 使用示例：
     * boolean exists = KafkaUtils.kafkaTopicExists("localhost:9092", "test-topic");
     */
    public static boolean kafkaTopicExists(String bootStrapServer, String kafkaTopicName) {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootStrapServer);
        try {
            AdminClient adminClient = AdminClient.create(properties);
            // 直接查询指定主题的元数据
            Map<String, TopicDescription> stringTopicDescriptionMap = adminClient.describeTopics(Collections.singleton(kafkaTopicName)).allTopicNames().get();
            // 若返回的map包含该主题，则存在
            System.err.println(stringTopicDescriptionMap);
            return stringTopicDescriptionMap.containsKey(kafkaTopicName);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof UnknownTopicOrPartitionException) {
                return false;
            }
            throw new RuntimeException("查询主题元数据失败", e);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * 删除Kafka主题
     *
     * @param bootStrapServer Kafka服务器地址
     * @param kafkaTopicName 要删除的主题名称
     * @return 删除成功返回true，否则返回false
     *
     * 使用示例：
     * boolean deleted = KafkaUtils.delTopic("localhost:9092", "test-topic");
     */
    public static boolean delTopic(String bootStrapServer, String kafkaTopicName){
        if (kafkaTopicExists(bootStrapServer, kafkaTopicName)){
            Properties properties = new Properties();
            properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootStrapServer);
            try{
                AdminClient adminClient = AdminClient.create(properties);
                adminClient.deleteTopics(Collections.singleton(kafkaTopicName)).all().get();
                Thread.sleep(2000);
                logger.warn("del kafka topic -> {}", kafkaTopicName);
                return !kafkaTopicExists(bootStrapServer, kafkaTopicName);
            } catch (ExecutionException | InterruptedException e) {
                logger.error("删除Kafka主题失败，topic={}", kafkaTopicName, e);
                throw new RuntimeException(e);
            }
        }
        logger.warn("kafka topic is not exist {}", kafkaTopicName);
        return false;
    }

    /**
     * 创建Kafka主题
     *
     * @param bootstrapServers Kafka服务器地址
     * @param topicName 主题名称
     * @param partitions 分区数
     * @param replicationFactor 副本因子
     * @param recreateIfExists 如果主题存在是否重新创建
     *
     * 使用示例：
     * KafkaUtils.createKafkaTopic("localhost:9092", "test-topic", 3, (short)1, true);
     */
    public static void createKafkaTopic(String bootstrapServers, String topicName, int partitions, short replicationFactor, boolean recreateIfExists){
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try(AdminClient adminClient = AdminClient.create(props)) {
            boolean topicExists = kafkaTopicExists(bootstrapServers, topicName);
            if (topicExists && recreateIfExists){
                logger.info("主题 {} 已存在, 开始删除...", topicName);
                boolean deleteSuccess = delTopic(bootstrapServers, topicName);
                if (!deleteSuccess) {
                    logger.error("删除主题 {} 失败, 终止创建", topicName);
                }
                Thread.sleep(2000);
            }

            if (!kafkaTopicExists(bootstrapServers, topicName)){
                logger.info("开始创建主题 {}, 分区数：{}, 副本数：{}", topicName, partitions, replicationFactor);
                NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
                adminClient.createTopics(Collections.singleton(newTopic)).all().get();
                if (kafkaTopicExists(bootstrapServers, topicName)) {
                    logger.info("主题 {} 创建成功", topicName);
                } else {
                    logger.error("主题 {} 创建失败, 验证不存在", topicName);
                }
            }else {
                logger.info("主题 {} 已存在, 且无需删除 ", topicName);
            }

        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * 测试方法
     */
    public static void main(String[] args) {
        // 示例：创建主题
        createKafkaTopic("cdh01:9092,cdh02:9092,cdh03:9092", "realtime_v2_action_log", 6, (short) 1,
                kafkaTopicExists("cdh01:9092,cdh02:9092,cdh03:9092", "realtime_v2_action_log"));
    }
}