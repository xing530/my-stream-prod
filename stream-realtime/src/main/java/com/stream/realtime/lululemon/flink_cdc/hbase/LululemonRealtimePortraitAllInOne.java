package com.stream.realtime.lululemon.flink_cdc.hbase;

import com.alibaba.fastjson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.stream.core.EnvironmentSettingUtils;
import com.stream.core.KafkaUtils;
import com.stream.core.WaterMarkUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * 2025.11.20 终极版 - 所有类合为一个文件，直接拖进 IDEA 即可运行
 * 包含：Kafka 读取 → product_id 强关联 → 10秒聚合 → HBase 异步补全 → 终极梦想格式输出
 */
public class LululemonRealtimePortraitAllInOne {

    // ====================== 配置 ======================
    private static final String KAFKA_BOOTSTRAP = "172.19.2.151:9092";
    private static final String LOG_TOPIC = "realtime_v3_logs";
    private static final String COMMENT_TOPIC = "realtime_v3_order_comment_processed";
    private static final String LOG_GROUP = "portrait-log-group";
    private static final String COMMENT_GROUP = "portrait-comment-group";
    private static final String HBASE_TABLE = "user_info_base";
    private static final String HBASE_REST = "http://172.19.2.151:8070";

    // ====================== 主类 ======================
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        EnvironmentSettingUtils.defaultParameter(env);

        // 行为日志流
        SingleOutputStreamOperator<JSONObject> portraitStream = env.fromSource(
                        KafkaUtils.buildKafkaSecureSource(KAFKA_BOOTSTRAP, LOG_TOPIC, LOG_GROUP, OffsetsInitializer.earliest()),
                        WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                        "kafka-log")
                .map(new MapuserImage())
                .filter(obj -> obj != null && obj.getString("userid") != null)
                .uid("portrait-stream");

        // 评论流
        SingleOutputStreamOperator<JSONObject> commentStream = env.fromSource(
                        KafkaUtils.buildKafkaSecureSource(KAFKA_BOOTSTRAP, COMMENT_TOPIC, COMMENT_GROUP, OffsetsInitializer.earliest()),
                        WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                        "kafka-comment")
                .map(new Mapcomment())
                .uid("comment-stream");

        // 核心处理流水线
        DataStream<JSONObject> finalRichPortrait = UserPortraitPipeline.build(portraitStream, commentStream);

        finalRichPortrait.print("=== 你的梦想输出（一模一样） ===");

        env.execute("Lululemon 实时用户画像终极版 - 2025.11.20");
    }

    // ====================== 管道编排 ======================
    static class UserPortraitPipeline {
        static DataStream<JSONObject> build(SingleOutputStreamOperator<JSONObject> portrait, SingleOutputStreamOperator<JSONObject> comment) {
            DataStream<JSONObject> joined = ProductIdJoin.process(portrait, comment);
            SingleOutputStreamOperator<JSONObject> aggregated = Aggregator10s.aggregate(joined);
            SingleOutputStreamOperator<JSONObject> enriched = AsyncDataStream.unorderedWait(
                    aggregated, new HBaseEnrich(), 3000, TimeUnit.MILLISECONDS, 200);
            return enriched.map(new DreamFormatter()).uid("final-dream");
        }
    }

    // ====================== product_id 强关联 ======================
    static class ProductIdJoin {
        private static final MapStateDescriptor<String, Set<String>> P2U = new MapStateDescriptor<>(
                "p2u", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(new TypeHint<Set<String>>() {}));
        private static final MapStateDescriptor<String, JSONObject> U2P = new MapStateDescriptor<>(
                "u2p", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(new TypeHint<JSONObject>() {}));

        static DataStream<JSONObject> process(SingleOutputStreamOperator<JSONObject> portrait, SingleOutputStreamOperator<JSONObject> comment) {
            BroadcastStream<JSONObject> bc = portrait
                    .assignTimestampsAndWatermarks(WatermarkStrategy.<JSONObject>forBoundedOutOfOrderness(Duration.ofMinutes(60))
                            .withTimestampAssigner(new SerializableTimestampAssigner<JSONObject>() {
                                @Override
                                public long extractTimestamp(JSONObject e, long t) {
                                    return e.getLongValue("ts") * 1000L;
                                }
                            }))
                    .broadcast(P2U, U2P);

            return comment.connect(bc).process(new BroadcastProcessFunction<JSONObject, JSONObject, JSONObject>() {
                @Override
                public void processBroadcastElement(JSONObject p, Context ctx, Collector<JSONObject> out) throws Exception {
                    BroadcastState<String, Set<String>> pState = ctx.getBroadcastState(P2U);
                    BroadcastState<String, JSONObject> uState = ctx.getBroadcastState(U2P);
                    String uid = p.getString("userid");
                    if (uid == null) return;
                    uState.put(uid, p);

                    Set<String> ids = new HashSet<String>();
                    if (p.containsKey("product_info")) {
                        JSONArray arr = p.getJSONObject("product_info").getJSONArray("product_ids");
                        if (arr != null) for (int i = 0; i < arr.size(); i++) {
                            String clean = arr.getString(i).replace("\n", "").trim();
                            if (!clean.isEmpty()) ids.add(clean);
                        }
                    }
                    String single = p.getString("product_id");
                    if (single != null) ids.add(single.replace("\n", "").trim());

                    for (String pid : ids) {
                        Set<String> set = pState.get(pid);
                        if (set == null) set = new HashSet<String>();
                        set.add(uid);
                        pState.put(pid, set);
                    }
                }

                @Override
                public void processElement(JSONObject c, ReadOnlyContext ctx, Collector<JSONObject> out) throws Exception {
                    String pid = c.getString("product_id");
                    if (pid == null) return;
                    String clean = pid.trim();
                    ReadOnlyBroadcastState<String, Set<String>> pState = ctx.getBroadcastState(P2U);
                    ReadOnlyBroadcastState<String, JSONObject> uState = ctx.getBroadcastState(U2P);
                    Set<String> uids = pState.get(clean);
                    if (uids == null) return;
                    for (String uid : uids) {
                        JSONObject portrait = uState.get(uid);
                        if (portrait == null) continue;
                        JSONObject r = new JSONObject();
                        r.putAll(portrait);
                        r.putAll(c);
                        out.collect(r);
                    }
                }
            }).name("product_id_join").uid("product_id_join");
        }
    }

    // ====================== 10秒聚合 ======================
    static class Aggregator10s {
        static SingleOutputStreamOperator<JSONObject> aggregate(DataStream<JSONObject> stream) {
            return stream.keyBy(new KeySelector<JSONObject, String>() {
                        @Override
                        public String getKey(JSONObject j) throws Exception {
                            return j.getString("userid");
                        }
                    })
                    .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                    .aggregate(new PortraitAggFunc(), new PortraitWindowFunc())
                    .uid("10s-agg");
        }
    }

    static class PortraitAggFunc implements AggregateFunction<JSONObject, PortraitAggFunc.Acc, PortraitAggFunc.Acc> {
        static class Acc {
            String userid;
            Set<Tuple2<String, String>> devices = new HashSet<Tuple2<String, String>>();
            List<Long> loginTs = new ArrayList<Long>();
            Set<String> keywords = new HashSet<String>();
            Set<String> productIds = new HashSet<String>();
        }

        @Override public PortraitAggFunc.Acc createAccumulator() { return new Acc(); }
        @Override public PortraitAggFunc.Acc add(JSONObject v, PortraitAggFunc.Acc a) {
            a.userid = v.getString("userid");
            if ("login".equals(v.getString("log_type"))) a.loginTs.add(v.getLongValue("ts"));
            JSONObject dev = v.getJSONObject("device_info");
            if (dev != null) a.devices.add(Tuple2.of(dev.getString("brand"), dev.getString("plat")));
            JSONArray kw = v.getJSONArray("keywords");
            if (kw != null) for (int i = 0; i < kw.size(); i++) a.keywords.add(kw.getString(i));
            String pid = v.getString("product_id");
            if (pid != null) a.productIds.add(pid);
            return a;
        }
        @Override public PortraitAggFunc.Acc getResult(PortraitAggFunc.Acc a) { return a; }
        @Override public PortraitAggFunc.Acc merge(PortraitAggFunc.Acc a, PortraitAggFunc.Acc b) { 
            a.devices.addAll(b.devices); 
            a.loginTs.addAll(b.loginTs); 
            a.keywords.addAll(b.keywords); 
            a.productIds.addAll(b.productIds); 
            return a; 
        }
    }

    static class PortraitWindowFunc extends org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction<PortraitAggFunc.Acc, JSONObject, String, TimeWindow> {
        private static final SimpleDateFormat fmt = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        private static final SimpleDateFormat dsFmt = new SimpleDateFormat("yyyy-MM-dd");
        @Override public void process(String key, Context ctx, Iterable<PortraitAggFunc.Acc> it, Collector<JSONObject> out) {
            PortraitAggFunc.Acc a = it.iterator().next();
            JSONObject r = new JSONObject();
            r.put("userid", a.userid);
            r.put("username", "");
            r.put("ds", dsFmt.format(new Date(ctx.window().getEnd())));
            r.put("ts", ctx.window().getEnd() / 1000);

            // login_time
            JSONArray loginArr = new JSONArray();
            for (Long ts : a.loginTs) loginArr.add(fmt.format(new Date(ts * 1000)));
            r.put("login_time", loginArr);

            // device_info
            JSONObject devInfo = new JSONObject();
            JSONArray devArr = new JSONArray();
            for (Tuple2<String, String> d : a.devices) {
                JSONArray arr = new JSONArray();
                arr.add(d.f0);
                arr.add(d.f1);
                devArr.add(arr);
            }
            devInfo.put("devices", devArr);
            r.put("device_info", devInfo);

            // search_info
            JSONObject searchInfo = new JSONObject();
            searchInfo.put("keywords", new JSONArray(new ArrayList<String>(a.keywords)));
            r.put("search_info", searchInfo);

            // product_info
            JSONObject prodInfo = new JSONObject();
            prodInfo.put("product_ids", new JSONArray(new ArrayList<String>(a.productIds)));
            r.put("product_info", prodInfo);

            r.put("user_base_info", new JSONObject());
            r.put("consumption_level", "");
            r.put("shoping_gender", new JSONObject());
            r.put("category_info", new JSONObject());

            out.collect(r);
        }
    }

    // ====================== HBase 异步补全 ======================
    static class HBaseEnrich extends RichAsyncFunction<JSONObject, JSONObject> {
        private transient java.util.concurrent.ExecutorService executor;
        private final ObjectMapper mapper = new ObjectMapper();

        @Override public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
            executor = java.util.concurrent.Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() * 2);
        }

        @Override public void asyncInvoke(JSONObject input, ResultFuture<JSONObject> resultFuture) {
            String uid = input.getString("userid");
            if (uid == null) { 
                resultFuture.complete(Collections.singletonList(input)); 
                return; 
            }

            CompletableFuture<String> future = CompletableFuture.supplyAsync(new java.util.function.Supplier<String>() {
                @Override
                public String get() {
                    try {
                        String filter = "SingleColumnValueFilter('ext','user_id',=,'binary:" + uid + "')";
                        String url = HBASE_REST + "/" + HBASE_TABLE + "/*?filter=" + URLEncoder.encode(filter, "UTF-8");
                        HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
                        conn.setRequestMethod("GET");
                        conn.setRequestProperty("Accept", "application/json");
                        if (conn.getResponseCode() == 200) {
                            StringBuilder sb = new StringBuilder();
                            java.util.Scanner scanner = new java.util.Scanner(conn.getInputStream(), "UTF-8");
                            while (scanner.hasNext()) {
                                sb.append(scanner.next());
                            }
                            scanner.close();
                            return sb.toString();
                        }
                    } catch (Exception e) { /* ignore */ }
                    return null;
                }
            }, (java.util.concurrent.Executor) executor);
            
            future.thenAccept(new java.util.function.Consumer<String>() {
                @Override
                public void accept(String resp) {
                    try {
                        if (resp != null && !resp.isEmpty()) {
                            JsonNode rows = mapper.readTree(resp).path("Row");
                            if (rows.size() > 0) {
                                JsonNode row = rows.get(0);
                                JsonNode cells = row.path("Cell");
                                JSONObject base = input.getJSONObject("user_base_info");
                                if (base == null) base = new JSONObject();

                                for (JsonNode cell : cells) {
                                    String col = decode(cell.path("column").asText());
                                    String val = decode(cell.path("$").asText());
                                    if ("basic:uname".equals(col)) {
                                        base.put("uname", val); 
                                        input.put("username", val);
                                    } else if ("basic:birthday".equals(col)) {
                                        base.put("birthday", val);
                                    } else if ("basic:gender".equals(col)) {
                                        base.put("gender", "1".equals(val) ? "男" : "女");
                                    } else if ("contact:phone_num".equals(col)) {
                                        base.put("phone_num", val);
                                    } else if ("contact:address".equals(col)) {
                                        base.put("address", val);
                                    }
                                }
                                input.put("user_base_info", base);
                            }
                        }
                    } catch (Exception ignored) {}
                    resultFuture.complete(Collections.singletonList(input));
                }
            });
        }

        private String decode(String s) {
            try { return new String(Base64.getDecoder().decode(s), "UTF-8"); }
            catch (Exception e) { return s; }
        }

        @Override public void close() throws Exception { if (executor != null) executor.shutdown(); }
    }

    // ====================== 终极梦想格式化 ======================
    static class DreamFormatter implements MapFunction<JSONObject, JSONObject> {
        private static final SimpleDateFormat fmt = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

        @Override public JSONObject map(JSONObject j) throws Exception {
            JSONObject r = new JSONObject();

            r.put("userid", j.getString("userid"));
            r.put("username", j.getString("username"));
            r.put("ds", j.getString("ds"));
            r.put("ts", j.getLongValue("ts"));

            r.put("user_base_info", j.getJSONObject("user_base_info"));
            r.put("login_time", j.getJSONArray("login_time"));
            r.put("device_info", j.getJSONObject("device_info"));
            r.put("search_info", j.getJSONObject("search_info"));

            // product_info 清洗
            JSONObject pi = new JSONObject();
            JSONArray clean = new JSONArray();
            JSONArray raw = j.getJSONObject("product_info").getJSONArray("product_ids");
            if (raw != null) for (int i = 0; i < raw.size(); i++) {
                String id = raw.getString(i).replace("\n", "").trim();
                if (!id.isEmpty()) clean.add(id);
            }
            pi.put("product_ids", clean);
            r.put("product_info", pi);

            // consumption_level
            double total = j.getDoubleValue("total_amount");
            String level = total <= 2000 ? "lows" : total <= 5000 ? "midia" : "high";
            r.put("consumption_level", level);

            // sensitive_word
            JSONArray sw = new JSONArray();
            JSONArray words = j.getJSONArray("sensitive_words");
            if (words != null && words.size() > 0) {
                JSONObject item = new JSONObject();
                item.put("评论时间", j.containsKey("created_at") ? fmt.format(new Date(j.getLongValue("created_at"))) : "");
                item.put("comment", j.getString("processed_comment"));
                item.put("sensitive_words", words);
                item.put("order_id", j.getString("order_id"));
                sw.add(item);
            }
            while (sw.size() < 3) sw.add(new JSONObject());
            r.put("sensitive_word", sw);

            JSONObject shopingGender = new JSONObject();
            shopingGender.put("gender", "");
            shopingGender.put("shoping_id", new JSONArray());
            r.put("shoping_gender", shopingGender);
            r.put("category_info", new JSONObject());

            // comment_info
            JSONObject ci = new JSONObject();
            ci.put("comment_id", j.get("id"));
            ci.put("product_id", j.getString("product_id"));
            ci.put("brand_series", j.getString("brand_series"));
            ci.put("product", j.getString("product"));
            ci.put("blocked", j.getBooleanValue("blocked"));
            ci.put("sale_amount", j.getDouble("sale_amount"));
            ci.put("sale_num", j.getInteger("sale_num"));
            ci.put("level_code", j.getInteger("level_code"));
            ci.put("total_amount", j.getDouble("total_amount"));
            ci.put("size", j.getString("size"));
            r.put("comment_info", ci);

            return r;
        }
    }

    // ====================== Map 函数 ======================
    static class MapuserImage implements MapFunction<String, JSONObject> {
        @Override public JSONObject map(String s) throws Exception {
            JSONObject o = JSON.parseObject(s);
            JSONObject r = new JSONObject();
            r.put("userid", o.getString("user_id"));
            r.put("ts", o.getLong("ts"));
            r.put("log_type", o.getString("log_type"));
            r.put("product_id", o.getString("product_id"));

            JSONObject dev = o.getJSONObject("device");
            if (dev != null) {
                JSONObject di = new JSONObject();
                di.put("brand", dev.getString("brand"));
                di.put("plat", dev.getString("plat"));
                r.put("device_info", di);
            }
            JSONArray kw = o.getJSONArray("keywords");
            r.put("keywords", kw != null ? kw : new JSONArray());
            return r.getString("userid") != null ? r : null;
        }
    }

    static class Mapcomment implements MapFunction<String, JSONObject> {
        @Override public JSONObject map(String s) throws Exception { return JSON.parseObject(s); }
    }
}