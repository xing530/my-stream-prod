package com.stream.realtime.lululemon.flink_sql.page_Hot_words_national;

import com.alibaba.fastjson2.JSONObject;
import com.stream.core.KafkaUtils;
import com.stream.realtime.lululemon.flink_sql.page_Hot_words_national.utils.IPUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

/**
 * 实时按 省-市-运营商 统计 UV → UPSERT 到 Doris
 * 按天分组，每天独立统计
 */
public class ProvinceCityStatsJob {

    private static final String KAFKA_TOPIC      = "realtime_v3_logs";
    private static final String BOOTSTRAP_SERVER = "172.19.2.151:9092";
    private static final String GROUP_ID         = "flink-prov-city-stats";

    /* Doris JDBC 配置 */
    private static final String DORIS_URL      = "jdbc:mysql://172.19.2.151:9030/realtime_db?useSSL=false&serverTimezone=Asia/Shanghai";
    private static final String DORIS_USER     = "root";
    private static final String DORIS_PASSWORD = "";

    // 北京时区
    private static final ZoneId BEIJING_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter DAY_DF = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        /* 1. 读 Kafka */
        DataStreamSource<String> source = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(BOOTSTRAP_SERVER, KAFKA_TOPIC, GROUP_ID, OffsetsInitializer.earliest()),
                WatermarkStrategy.noWatermarks(),
                "kafka-source");

        /* 2. 解析 & 补充省-市-运营商信息 */
        DataStream<LogEvent> events = source.map(new MapFunction<String, LogEvent>() {
            @Override
            public LogEvent map(String value) throws Exception {
                try {
                    JSONObject root = JSONObject.parseObject(value);
                    JSONObject gis  = root.getJSONObject("gis");
                    String ip       = gis == null ? null : gis.getString("ip");

                    // 获取省、市和运营商信息
                    String province = IPUtils.getLocationByIP(ip);
                    String city = IPUtils.getCityByIP(ip);
                    String isp = IPUtils.getISPByIP(ip);

                    if (province == null || province.isEmpty()) {
                        province = "未知地区";
                    }
                    if (city == null || city.isEmpty()) {
                        city = "未知城市";
                    }
                    if (isp == null || isp.isEmpty()) {
                        isp = "未知运营商";
                    }

                    long tsRaw = root.getLongValue("ts");

                    // 正确的时间戳处理逻辑
                    long timestamp;
                    if (tsRaw >= 1_000_000_000_000L) {
                        // 已经是毫秒时间戳
                        timestamp = tsRaw;
                    } else if (tsRaw >= 1_000_000_000L) {
                        // 秒时间戳，转换为毫秒
                        timestamp = tsRaw * 1000L;
                    } else {
                        // 未知格式，使用当前时间
                        timestamp = System.currentTimeMillis();
                        System.err.printf("⚠️ 未知时间戳格式: tsRaw=%d, 使用当前时间%n", tsRaw);
                    }

                    long userId = root.getLongValue("user_id");

                    // 转换为北京时间日期
                    ZonedDateTime beijingTime = Instant.ofEpochMilli(timestamp)
                            .atZone(BEIJING_ZONE);
                    String dateStr = beijingTime.format(DAY_DF);
                    String timeStr = beijingTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

                    System.out.printf("📊 解析日志: ip=%s, userId=%d, ts=%d -> %s(%s) -> %s,%s,%s%n",
                            ip, userId, tsRaw, timeStr, dateStr, province, city, isp);

                    return new LogEvent(province, city, isp, userId, timestamp, dateStr);
                } catch (Exception e) {
                    System.err.println("❌ 解析日志失败: " + value + ", error: " + e.getMessage());
                    e.printStackTrace();
                    String currentDate = Instant.now().atZone(BEIJING_ZONE).format(DAY_DF);
                    return new LogEvent("未知地区", "未知城市", "未知运营商", 0L, System.currentTimeMillis(), currentDate);
                }
            }
        });

        /* 3. 按 日期|省份|城市|运营商 分组统计 UV */
        DataStream<ProvinceCityStat> statStream =
                events.keyBy(e -> e.date + "|" + e.province + "|" + e.city + "|" + e.isp)
                        .process(new DailyProvinceCityCounter())
                        .name("daily-province-city-isp-stat");

        /* 3.1 打印到控制台 */
        DataStream<ProvinceCityStat> printed = statStream
                .map(stat -> {
                    System.out.printf("[DailyStat] dt=%s, province=%s, city=%s, isp=%s, userCount=%d%n",
                            stat.dt, stat.province, stat.city, stat.isp, stat.userCount);
                    return stat;
                })
                .name("print-to-console");

        /* 4. 容错写入 Doris */
        printed.addSink(new DorisUpsertSink())
                .name("doris-upsert");

        env.execute("ProvinceCityISPStats2Doris");
    }

    /* =========================  事件 POJO  ========================= */
    public static class LogEvent {
        public String province;
        public String city;
        public String isp;
        public long userId;
        public long timestamp;
        public String date; // 存储日期字符串，避免重复计算

        public LogEvent(String province, String city, String isp, long userId, long timestamp, String date) {
            this.province = province;
            this.city = city;
            this.isp = isp;
            this.userId = userId;
            this.timestamp = timestamp;
            this.date = date;
        }
    }

    /* =========================  统计结果 POJO  ========================= */
    public static class ProvinceCityStat {
        public String dt;
        public String province;
        public String city;
        public String isp;
        public long userCount;

        public ProvinceCityStat(String dt, String province, String city, String isp, long userCount) {
            this.dt = dt;
            this.province = province;
            this.city = city;
            this.isp = isp;
            this.userCount = userCount;
        }
    }

    /* =========================  按天统计逻辑  ========================= */
    public static class DailyProvinceCityCounter extends KeyedProcessFunction<String, LogEvent, ProvinceCityStat> {

        // 使用MapState存储每个用户ID，实现UV去重
        private MapState<Long, Boolean> userState;

        // 存储当前用户数
        private ValueState<Long> userCountState;

        // 存储省份、城市、运营商信息
        private ValueState<String> provinceState;
        private ValueState<String> cityState;
        private ValueState<String> ispState;
        private ValueState<String> dateState;

        @Override
        public void open(Configuration parameters) throws Exception {
            // 初始化用户状态（用于UV去重）
            userState = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("users",
                            TypeInformation.of(new TypeHint<Long>() {}),
                            TypeInformation.of(new TypeHint<Boolean>() {})));

            // 初始化用户数状态
            userCountState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("userCount", Long.class, 0L));

            // 初始化地理位置信息状态
            provinceState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("province", String.class));
            cityState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("city", String.class));
            ispState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("isp", String.class));
            dateState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("date", String.class));
        }

        @Override
        public void processElement(LogEvent value, Context ctx, Collector<ProvinceCityStat> out) throws Exception {
            // 从事件中直接获取日期（已在map阶段计算好）
            String eventDate = value.date;

            // 从key中提取日期部分
            String currentKey = ctx.getCurrentKey();
            String keyDate = currentKey.split("\\|")[0];

            // 验证日期一致性
            if (!keyDate.equals(eventDate)) {
                System.err.printf("⚠️ 日期不匹配: keyDate=%s, eventDate=%s, userId=%d%n",
                        keyDate, eventDate, value.userId);
                return;
            }

            // 初始化或获取当前用户数
            Long currentUserCount = userCountState.value();
            if (currentUserCount == null) {
                currentUserCount = 0L;
            }

            boolean isNewUser = false;

            // 只有有效用户ID才进行统计
            if (value.userId != 0L && !userState.contains(value.userId)) {
                userState.put(value.userId, true);
                currentUserCount += 1;
                userCountState.update(currentUserCount);
                isNewUser = true;

                System.out.printf("👤 新用户: userId=%d, day=%s, location=%s|%s|%s, currentUV=%d%n",
                        value.userId, eventDate, value.province, value.city, value.isp, currentUserCount);
            }

            // 更新地理位置信息（只在第一次时设置）
            if (provinceState.value() == null && value.province != null) {
                provinceState.update(value.province);
            }
            if (cityState.value() == null && value.city != null) {
                cityState.update(value.city);
            }
            if (ispState.value() == null && value.isp != null) {
                ispState.update(value.isp);
            }
            if (dateState.value() == null && eventDate != null) {
                dateState.update(eventDate);
            }

            // 输出统计结果（每次有新用户时输出）
            if (isNewUser) {
                String province = provinceState.value() != null ? provinceState.value() : "未知地区";
                String city = cityState.value() != null ? cityState.value() : "未知城市";
                String isp = ispState.value() != null ? ispState.value() : "未知运营商";
                String date = dateState.value() != null ? dateState.value() : eventDate;

                out.collect(new ProvinceCityStat(date, province, city, isp, currentUserCount));
            }
        }
    }

    /* =========================  容错 Doris Sink  ========================= */

    /* =========================  容错 Doris Sink  ========================= */
    public static class DorisUpsertSink extends RichSinkFunction<ProvinceCityStat> {
        private transient Connection conn;
        private transient PreparedStatement ps;

        // Doris UNIQUE KEY 模型：直接INSERT即可，重复数据会自动更新
        private static final String INSERT_SQL =
                "INSERT INTO realtime_db.province_city_isp_stats (dt, province, city, isp, user_count) " +
                        "VALUES (?,?,?,?,?)";

        @Override
        public void open(Configuration parameters) throws Exception {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver");
                conn = DriverManager.getConnection(DORIS_URL, DORIS_USER, DORIS_PASSWORD);
                ps = conn.prepareStatement(INSERT_SQL);
                System.out.println("✅ Doris连接成功，使用UNIQUE KEY模型");

                // 测试连接和表结构
                testDorisConnection();
            } catch (Exception e) {
                System.err.println("⚠️ Doris初始连接失败：" + e.getMessage());
                conn = null;
                ps = null;
            }
        }

        @Override
        public void invoke(ProvinceCityStat stat, Context context) {
            try {
                ensureConnection();
                if (ps == null) {
                    System.err.printf("⚠️ 跳过写入(连接不可用): dt=%s, province=%s, city=%s, isp=%s, userCount=%d%n",
                            stat.dt, stat.province, stat.city, stat.isp, stat.userCount);
                    return;
                }

                // 直接INSERT，Doris会自动处理重复键
                ps.setString(1, stat.dt);
                ps.setString(2, stat.province);
                ps.setString(3, stat.city);
                ps.setString(4, stat.isp);
                ps.setLong(5, stat.userCount);

                int affectedRows = ps.executeUpdate();
                System.out.printf("✅ 写入Doris成功: dt=%s, %s|%s|%s, UV=%d, 影响行数=%d%n",
                        stat.dt, stat.province, stat.city, stat.isp, stat.userCount, affectedRows);

            } catch (Exception ex) {
                System.err.println("❌ 写入失败: " + ex.getMessage());
                // 如果是表结构问题，给出提示
                if (ex.getMessage().contains("Table") || ex.getMessage().contains("doesn't exist")) {
                    System.err.println("💡 提示：请确保Doris表已创建且使用UNIQUE KEY模型");
                    System.err.println("💡 执行: SHOW CREATE TABLE realtime_db.province_city_isp_stats;");
                }
                safeClose();
            }
        }

        /**
         * 测试Doris连接和表结构
         */
        private void testDorisConnection() {
            try {
                PreparedStatement testStmt = conn.prepareStatement(
                        "SHOW CREATE TABLE realtime_db.province_city_isp_stats"
                );
                ResultSet rs = testStmt.executeQuery();
                if (rs.next()) {
                    String createTableSQL = rs.getString(2);
                    System.out.println("📋 Doris表结构:");
                    System.out.println(createTableSQL);

                    // 检查表是否使用UNIQUE KEY模型
                    if (createTableSQL.contains("UNIQUE KEY")) {
                        System.out.println("✅ 表使用UNIQUE KEY模型，支持自动更新");
                    } else if (createTableSQL.contains("AGGREGATE KEY")) {
                        System.out.println("✅ 表使用AGGREGATE KEY模型，支持聚合更新");
                    } else {
                        System.out.println("⚠️ 表可能使用DUPLICATE KEY模型，重复数据会产生多行");
                    }
                } else {
                    System.err.println("❌ 表不存在，请先创建表");
                    System.err.println("💡 执行创建表SQL:");
                    System.err.println(
                            "CREATE TABLE realtime_db.province_city_isp_stats (\n" +
                                    "    dt VARCHAR(10) NOT NULL COMMENT '统计日期',\n" +
                                    "    province VARCHAR(50) NOT NULL COMMENT '省份',\n" +
                                    "    city VARCHAR(50) NOT NULL COMMENT '城市', \n" +
                                    "    isp VARCHAR(20) NOT NULL COMMENT '运营商',\n" +
                                    "    user_count BIGINT NOT NULL DEFAULT 0 COMMENT '用户数',\n" +
                                    "    update_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '更新时间'\n" +
                                    ") ENGINE=OLAP\n" +
                                    "UNIQUE KEY(dt, province, city, isp)\n" +
                                    "DISTRIBUTED BY HASH(dt, province) BUCKETS 10\n" +
                                    "PROPERTIES (\n" +
                                    "    \"replication_num\" = \"1\",\n" +
                                    "    \"in_memory\" = \"false\",\n" +
                                    "    \"storage_format\" = \"V2\"\n" +
                                    ");"
                    );
                }
                testStmt.close();
            } catch (Exception e) {
                System.err.println("❌ 测试表结构失败: " + e.getMessage());
            }
        }

        private void ensureConnection() {
            try {
                if (conn == null || conn.isClosed()) {
                    conn = DriverManager.getConnection(DORIS_URL, DORIS_USER, DORIS_PASSWORD);
                    ps = conn.prepareStatement(INSERT_SQL);
                    System.out.println("✅ Doris连接已恢复");
                }
            } catch (Exception e) {
                System.err.println("❌ Doris连接恢复失败: " + e.getMessage());
                conn = null;
                ps = null;
            }
        }

        private void safeClose() {
            try { if (ps != null) ps.close(); } catch (Exception ignore) {}
            try { if (conn != null) conn.close(); } catch (Exception ignore) {}
            ps = null;
            conn = null;
        }

        @Override
        public void close() {
            safeClose();
        }
    }

}