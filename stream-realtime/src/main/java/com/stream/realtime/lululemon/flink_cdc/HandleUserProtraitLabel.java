package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashSet;
import java.util.Set;
import java.util.List;
import java.util.ArrayList;
import java.util.TimeZone;

public class HandleUserProtraitLabel {

    private static final Logger LOG = LoggerFactory.getLogger(HandleUserProtraitLabel.class);

    /**
     * 第一层：数据聚合层
     */
    public static class DataAggregationLayer {

        /**
         * 用户画像累加器
         */
        public static class UserPortraitAccumulator {
            private String userid;
            private String username;
            private JSONObject userBaseInfo;
            private Set<Tuple2<String, String>> devices;  // 设备信息 (brand, plat)
            private Set<String> loginTimes;               // 登录时间（格式化后的字符串，使用Set去重）
            private Set<String> searchKeywords;           // 搜索关键词
            private Set<String> productIds;               // 产品ID集合
            private List<JSONObject> sensitiveWords;      // 敏感词记录
            private List<JSONObject> comments;            // 评论信息列表
            private Double totalAmount;                   // 总消费金额
            private String gender;                        // 性别
            private Set<String> purchasedProducts;        // 购买的产品名称集合（用于判断购物性别）
            private Integer isCheckSensitiveComment;      // 敏感评论检查状态
            private String heightAvg;                     // 身高平均值
            private String weightAvg;                     // 体重平均值

            public UserPortraitAccumulator() {
                this.devices = new HashSet<>();
                this.loginTimes = new HashSet<>();
                this.searchKeywords = new HashSet<>();
                this.productIds = new HashSet<>();
                this.sensitiveWords = new ArrayList<>();
                this.comments = new ArrayList<>();
                this.totalAmount = 0.0;
                this.userBaseInfo = new JSONObject();
                this.purchasedProducts = new HashSet<>();
                this.isCheckSensitiveComment = 0; // 默认0
                this.heightAvg = "";
                this.weightAvg = "";
            }

            // Getter和Setter方法
            public String getUserid() { return userid; }
            public void setUserid(String userid) { this.userid = userid; }

            public String getUsername() { return username; }
            public void setUsername(String username) { this.username = username; }

            public JSONObject getUserBaseInfo() { return userBaseInfo; }
            public void setUserBaseInfo(JSONObject userBaseInfo) { this.userBaseInfo = userBaseInfo; }

            public Set<Tuple2<String, String>> getDevices() { return devices; }
            public void addDevice(Tuple2<String, String> device) { this.devices.add(device); }

            public Set<String> getLoginTimes() { return loginTimes; }
            public void addLoginTime(String loginTime) { this.loginTimes.add(loginTime); }

            public Set<String> getSearchKeywords() { return searchKeywords; }
            public void addSearchKeyword(String keyword) { this.searchKeywords.add(keyword); }

            public Set<String> getProductIds() { return productIds; }
            public void addProductId(String productId) { this.productIds.add(productId); }

            public List<JSONObject> getSensitiveWords() { return sensitiveWords; }
            public void addSensitiveWord(JSONObject sensitiveWord) { this.sensitiveWords.add(sensitiveWord); }

            public List<JSONObject> getComments() { return comments; }
            public void addComment(JSONObject comment) {
                if (comment != null) {
                    this.comments.add(comment);
                }
            }

            public Double getTotalAmount() { return totalAmount; }
            public void addTotalAmount(Double amount) {
                if (amount != null) {
                    this.totalAmount += amount;
                }
            }

            public String getGender() { return gender; }
            public void setGender(String gender) { this.gender = gender; }

            public Set<String> getPurchasedProducts() { return purchasedProducts; }
            public void addPurchasedProduct(String product) {
                if (product != null && !product.trim().isEmpty()) {
                    this.purchasedProducts.add(product);
                }
            }

            public Integer getIsCheckSensitiveComment() { return isCheckSensitiveComment; }
            public void setIsCheckSensitiveComment(Integer isCheckSensitiveComment) {
                this.isCheckSensitiveComment = isCheckSensitiveComment;
            }

            public String getHeightAvg() { return heightAvg; }
            public void setHeightAvg(String heightAvg) { this.heightAvg = heightAvg; }

            public String getWeightAvg() { return weightAvg; }
            public void setWeightAvg(String weightAvg) { this.weightAvg = weightAvg; }
        }

        /**
         * 用户画像聚合函数
         */
        public static class UserPortraitAggregateFunction
                implements AggregateFunction<JSONObject, UserPortraitAccumulator, UserPortraitAccumulator> {

            @Override
            public UserPortraitAccumulator createAccumulator() {
                return new UserPortraitAccumulator();
            }

            @Override
            public UserPortraitAccumulator add(JSONObject value, UserPortraitAccumulator acc) {
                // 调用数据处理层
                return DataProcessingLayer.processUserData(value, acc);
            }

            @Override
            public UserPortraitAccumulator getResult(UserPortraitAccumulator acc) {
                return acc;
            }

            @Override
            public UserPortraitAccumulator merge(UserPortraitAccumulator a, UserPortraitAccumulator b) {
                a.getDevices().addAll(b.getDevices());
                a.getLoginTimes().addAll(b.getLoginTimes());
                a.getSearchKeywords().addAll(b.getSearchKeywords());
                a.getProductIds().addAll(b.getProductIds());
                a.getSensitiveWords().addAll(b.getSensitiveWords());
                a.getComments().addAll(b.getComments());
                a.addTotalAmount(b.getTotalAmount());
                a.getPurchasedProducts().addAll(b.getPurchasedProducts());
                // 合并敏感评论检查状态：如果任意一个为1，则结果为1
                if (b.getIsCheckSensitiveComment() == 1) {
                    a.setIsCheckSensitiveComment(1);
                }
                // 合并身高体重：优先使用非空值
                if (b.getHeightAvg() != null && !b.getHeightAvg().isEmpty()) {
                    a.setHeightAvg(b.getHeightAvg());
                }
                if (b.getWeightAvg() != null && !b.getWeightAvg().isEmpty()) {
                    a.setWeightAvg(b.getWeightAvg());
                }
                return a;
            }
        }
    }

    /**
     * 第二层：数据处理层
     */
    public static class DataProcessingLayer {

        private static SimpleDateFormat loginTimeFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        static {
            loginTimeFormat.setTimeZone(TimeZone.getTimeZone("GMT+8"));
        }

        /**
         * 处理用户数据
         */
        public static DataAggregationLayer.UserPortraitAccumulator processUserData(
                JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {

            // 设置用户ID
            String userId = value.getString("userid");
            acc.setUserid(userId);

            // 处理用户基础信息
            processUserBaseInfo(value, acc);

            // 处理登录时间
            processLoginTime(value, acc);

            // 处理设备信息
            processDeviceInfo(value, acc);

            // 处理搜索信息
            processSearchInfo(value, acc);

            // 处理产品ID信息
            processProductIdInfo(value, acc);

            // 处理敏感词信息
            processSensitiveWords(value, acc);

            // 处理评论信息
            processCommentInfo(value, acc);

            // 处理消费金额
            processConsumptionAmount(value, acc);

            // 处理购买产品信息（用于判断购物性别）
            processPurchasedProducts(value, acc);

            // 处理敏感评论检查状态
            processSensitiveCommentCheck(value, acc);

            // 处理身高体重信息
            processHeightWeightInfo(value, acc);

            return acc;
        }

        /**
         * 处理用户基础信息
         */
        private static void processUserBaseInfo(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            // 从HBase查询结果中获取用户基础信息
            JSONObject userBaseInfo = value.getJSONObject("user_base_info");

            if (userBaseInfo == null || userBaseInfo.isEmpty()) {
                LOG.warn("HBase查询结果为空或未找到user_base_info, userid: {}", value.getString("userid"));
                // 即使为空也创建基础结构
                userBaseInfo = new JSONObject();
                value.put("user_base_info", userBaseInfo);
            }

            acc.setUserBaseInfo(userBaseInfo);

            // 设置用户名和性别
            if (userBaseInfo.containsKey("uname")) {
                acc.setUsername(userBaseInfo.getString("uname"));
            }
            if (userBaseInfo.containsKey("gender")) {
                acc.setGender(userBaseInfo.getString("gender"));
            }
        }

        /**
         * 处理登录时间 - 格式化为字符串并去重
         */
        private static void processLoginTime(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            String logType = value.getString("log_type");
            if ("login".equals(logType)) {
                Long loginTime = value.getLong("ts");
                if (loginTime != null) {
                    String formattedTime = loginTimeFormat.format(new Date(loginTime * 1000));
                    acc.addLoginTime(formattedTime);
                }
            }
        }

        /**
         * 处理设备信息
         */
        private static void processDeviceInfo(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            JSONObject deviceInfo = value.getJSONObject("device_info");
            if (deviceInfo != null) {
                String brand = deviceInfo.getString("brand");
                String plat = deviceInfo.getString("plat");
                if (brand != null && plat != null) {
                    acc.addDevice(new Tuple2<>(brand, plat));
                }
            }
        }

        /**
         * 处理搜索信息
         */
        private static void processSearchInfo(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            String logType = value.getString("log_type");
            if ("search".equals(logType)) {
                JSONArray keywords = value.getJSONArray("keywords");
                if (keywords != null) {
                    for (int i = 0; i < keywords.size(); i++) {
                        String keyword = keywords.getString(i);
                        if (keyword != null && !keyword.trim().isEmpty()) {
                            acc.addSearchKeyword(keyword);
                        }
                    }
                }
            }
        }

        /**
         * 处理产品ID信息
         */
        private static void processProductIdInfo(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            String productId = value.getString("product_id");
            if (productId != null && !productId.trim().isEmpty()) {
                acc.addProductId(productId);
            }
        }

        /**
         * 处理敏感词信息 - 删除comment和processed_comment字段
         */
        private static void processSensitiveWords(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            JSONArray sensitiveWords = value.getJSONArray("sensitive_words");
            String sensitiveLevel = value.getString("sensitive_level");
            String orderId = value.getString("order_id");
            Long ts = value.getLong("ts");

            if (sensitiveWords != null && !sensitiveWords.isEmpty()) {
                JSONObject sensitiveRecord = new JSONObject();
                sensitiveRecord.put("sensitive_level", sensitiveLevel);
                sensitiveRecord.put("评论时间", formatTimestamp(ts));
                sensitiveRecord.put("order_id", orderId);
                sensitiveRecord.put("sensitive_words", sensitiveWords);

                acc.addSensitiveWord(sensitiveRecord);
            }
        }

        /**
         * 处理评论信息 - 删除blocked, level_code, comment_content, processed_comment字段，添加order_id
         */
        private static void processCommentInfo(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            String comment = value.getString("comment");
            if (comment != null && !comment.trim().isEmpty()) {
                JSONObject commentInfo = new JSONObject();
                commentInfo.put("comment_id", value.getInteger("id"));
                commentInfo.put("product_id", value.getString("product_id"));
                commentInfo.put("brand_series", value.getString("brand_series"));
                commentInfo.put("product", value.getString("product"));
                commentInfo.put("sale_amount", value.getDoubleValue("sale_amount"));
                commentInfo.put("sale_num", value.getInteger("sale_num"));
                commentInfo.put("total_amount", value.getDoubleValue("total_amount"));
                commentInfo.put("size", value.getString("size"));
                commentInfo.put("comment_time", formatTimestamp(value.getLong("ts")));
                commentInfo.put("order_id", value.getString("order_id"));

                acc.addComment(commentInfo);
            }
        }

        /**
         * 处理敏感评论检查状态
         */
        private static void processSensitiveCommentCheck(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            Boolean blocked = value.getBoolean("blocked");
            if (blocked != null && blocked) {
                acc.setIsCheckSensitiveComment(1);
            }
        }

        /**
         * 处理消费金额
         */
        private static void processConsumptionAmount(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            Double totalAmount = value.getDouble("total_amount");
            if (totalAmount != null && totalAmount > 0) {
                acc.addTotalAmount(totalAmount);
            }
        }

        /**
         * 处理购买产品信息（用于判断购物性别）
         */
        private static void processPurchasedProducts(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            String product = value.getString("product");
            if (product != null && !product.trim().isEmpty()) {
                acc.addPurchasedProduct(product);
            }
        }

        /**
         * 处理身高体重信息 - 从评论数据中获取
         */
        private static void processHeightWeightInfo(JSONObject value, DataAggregationLayer.UserPortraitAccumulator acc) {
            // 从评论数据中获取身高体重信息
            String heightAvg = value.getString("height_avg");
            String weightAvg = value.getString("weight_avg");

            // 如果当前数据中有身高体重信息，且累加器中为空，则设置
            if (heightAvg != null && !heightAvg.trim().isEmpty() &&
                    (acc.getHeightAvg() == null || acc.getHeightAvg().isEmpty())) {
                acc.setHeightAvg(heightAvg);
            }
            if (weightAvg != null && !weightAvg.trim().isEmpty() &&
                    (acc.getWeightAvg() == null || acc.getWeightAvg().isEmpty())) {
                acc.setWeightAvg(weightAvg);
            }
        }

        /**
         * 格式化时间戳
         */
        private static String formatTimestamp(Long timestamp) {
            if (timestamp == null) return "2025-00-00 00:00:00";
            try {
                SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                sdf.setTimeZone(TimeZone.getTimeZone("GMT+8"));
                return sdf.format(new Date(timestamp * 1000));
            } catch (Exception e) {
                return "2025-00-00 00:00:00";
            }
        }
    }

    /**
     * 第三层：数据格式化层
     */
    public static class DataFormattingLayer {

        private static SimpleDateFormat dateSdf = new SimpleDateFormat("yyyy-MM-dd");

        static {
            dateSdf.setTimeZone(TimeZone.getTimeZone("GMT+8"));
        }

        /**
         * 创建完整的用户画像
         */
        public static JSONObject createUserPortrait(
                DataAggregationLayer.UserPortraitAccumulator accumulator,
                TimeWindow window) {

            JSONObject result = new JSONObject();

            // 设置基础信息
            setBasicInfo(result, accumulator);

            // 设置登录时间信息
            setLoginTimeInfo(result, accumulator);

            // 设置设备信息
            setDeviceInfo(result, accumulator);

            // 设置搜索信息
            setSearchInfo(result, accumulator);

            // 设置产品ID信息
            setProductIdInfo(result, accumulator);

            // 设置敏感词信息
            setSensitiveWordInfo(result, accumulator);

            // 设置评论信息（支持多个评论）
            setCommentInfo(result, accumulator);

            // 设置购物性别信息
            setShopingGenderInfo(result, accumulator);

            // 设置敏感评论检查状态
            setSensitiveCommentCheck(result, accumulator);

            // 设置时间信息
            setTimeInfo(result, window);

            return result;
        }

        /**
         * 设置基础信息
         */
        private static void setBasicInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            result.put("userid", accumulator.getUserid());
            result.put("username", accumulator.getUsername() != null ? accumulator.getUsername() : "");

            // 创建完整的用户基础信息，包含身高体重
            JSONObject userBaseInfo = new JSONObject();
            if (accumulator.getUserBaseInfo() != null) {
                userBaseInfo.putAll(accumulator.getUserBaseInfo());
            }

            // 添加身高体重信息到user_base_info
            if (accumulator.getHeightAvg() != null && !accumulator.getHeightAvg().isEmpty()) {
                userBaseInfo.put("height_avg", accumulator.getHeightAvg());
            }
            if (accumulator.getWeightAvg() != null && !accumulator.getWeightAvg().isEmpty()) {
                userBaseInfo.put("weight_avg", accumulator.getWeightAvg());
            }

            result.put("user_base_info", userBaseInfo);

            // 设置消费水平
            String consumptionLevel = calculateConsumptionLevel(accumulator.getTotalAmount());
            result.put("consumption_level", consumptionLevel);
        }

        /**
         * 计算消费水平
         */
        private static String calculateConsumptionLevel(Double totalAmount) {
            if (totalAmount == null || totalAmount <= 0) return "low";
            if (totalAmount <= 2000) return "low";
            if (totalAmount <= 5000) return "mid";
            return "high";
        }

        /**
         * 设置登录时间信息 - 使用Set自动去重
         */
        private static void setLoginTimeInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            JSONArray loginTimeArr = new JSONArray();
            for (String loginTime : accumulator.getLoginTimes()) {
                loginTimeArr.add(loginTime);
            }
            result.put("login_time", loginTimeArr);
        }

        /**
         * 设置设备信息
         */
        private static void setDeviceInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            JSONObject deviceInfo = new JSONObject();
            JSONArray deviceArr = new JSONArray();
            for (Tuple2<String, String> device : accumulator.getDevices()) {
                JSONArray arr = new JSONArray();
                arr.add(device.f0);  // brand
                arr.add(device.f1);  // plat
                deviceArr.add(arr);
            }
            deviceInfo.put("devices", deviceArr);
            result.put("device_info", deviceInfo);
        }

        /**
         * 设置搜索信息
         */
        private static void setSearchInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            JSONObject searchInfo = new JSONObject();
            JSONArray keywordArr = new JSONArray();
            for (String keyword : accumulator.getSearchKeywords()) {
                keywordArr.add(keyword);
            }
            searchInfo.put("keywords", keywordArr);
            // 只有当有搜索关键词时才添加该字段
            if (!keywordArr.isEmpty()) {
                result.put("search_info", searchInfo);
            }
        }

        /**
         * 设置产品ID信息
         */
        private static void setProductIdInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            JSONObject productInfo = new JSONObject();
            JSONArray productIdArr = new JSONArray();
            for (String productId : accumulator.getProductIds()) {
                productIdArr.add(productId);
            }
            productInfo.put("product_ids", productIdArr);
            result.put("product_info", productInfo);
        }

        /**
         * 设置敏感词信息 - 去重处理，只保留必要字段
         */
        private static void setSensitiveWordInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            // 使用Set去重，基于评论时间+order_id
            Set<String> seenSensitiveRecords = new HashSet<>();
            JSONArray sensitiveWordArr = new JSONArray();

            for (JSONObject sensitiveWord : accumulator.getSensitiveWords()) {
                String key = sensitiveWord.getString("评论时间") + "_" + sensitiveWord.getString("order_id");
                if (!seenSensitiveRecords.contains(key)) {
                    seenSensitiveRecords.add(key);
                    sensitiveWordArr.add(sensitiveWord);
                }
            }

            result.put("sensitive_word", sensitiveWordArr);
        }

        /**
         * 设置评论信息 - 支持多个评论并去重，只保留必要字段
         */
        private static void setCommentInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            JSONObject commentInfo = new JSONObject();

            // 使用Set去重，基于comment_id + order_id
            Set<String> seenCommentKeys = new HashSet<>();
            JSONArray commentList = new JSONArray();

            for (JSONObject comment : accumulator.getComments()) {
                Integer commentId = comment.getInteger("comment_id");
                String orderId = comment.getString("order_id");
                String key = commentId + "_" + orderId;

                if (!seenCommentKeys.contains(key)) {
                    seenCommentKeys.add(key);
                    commentList.add(comment);
                }
            }

            // 按时间排序（最新的在前）
            commentList.sort((o1, o2) -> {
                JSONObject a = (JSONObject) o1;
                JSONObject b = (JSONObject) o2;
                String timeA = a.getString("comment_time");
                String timeB = b.getString("comment_time");
                return timeB.compareTo(timeA); // 降序排列
            });

            commentInfo.put("comment_list", commentList);
            commentInfo.put("comment_count", commentList.size());

            // 最新的评论信息（保持向后兼容）
            if (!commentList.isEmpty()) {
                // 创建新的JSON对象，避免引用问题
                JSONObject latestComment = new JSONObject();
                latestComment.putAll((JSONObject) commentList.get(0));
                commentInfo.put("latest_comment", latestComment);
            } else {
                commentInfo.put("latest_comment", new JSONObject());
            }

            result.put("comment_info", commentInfo);
        }

        /**
         * 设置购物性别信息 - 根据购买的产品判断性别
         */
        private static void setShopingGenderInfo(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            JSONObject shopingGender = new JSONObject();

            // 优先从user_base_info获取，其次根据购买产品判断
            String gender = "";
            JSONObject userBaseInfo = accumulator.getUserBaseInfo();
            if (userBaseInfo != null) {
                gender = userBaseInfo.getString("gender");
            }

            // 如果用户基础信息中没有性别，根据购买产品判断
            if (gender == null || gender.isEmpty()) {
                gender = determineGenderByProducts(accumulator.getPurchasedProducts());
            }

            shopingGender.put("gender", gender != null ? gender : "");

            // 购物ID可以从产品ID中提取
            JSONArray shopingIdArr = new JSONArray();
            for (String productId : accumulator.getProductIds()) {
                if (productId != null && !productId.trim().isEmpty()) {
                    shopingIdArr.add(productId);
                }
            }
            shopingGender.put("shoping_id", shopingIdArr);
            result.put("shoping_gender", shopingGender);
        }

        /**
         * 设置敏感评论检查状态
         */
        private static void setSensitiveCommentCheck(JSONObject result, DataAggregationLayer.UserPortraitAccumulator accumulator) {
            result.put("is_check_sensitive_comment", accumulator.getIsCheckSensitiveComment());
        }

        /**
         * 根据购买的产品判断性别
         */
        private static String determineGenderByProducts(Set<String> purchasedProducts) {
            int maleCount = 0;
            int femaleCount = 0;

            for (String product : purchasedProducts) {
                if (product != null) {
                    if (product.contains("男士") || product.contains("男款") || product.contains("男式")) {
                        maleCount++;
                    } else if (product.contains("女士") || product.contains("女款") || product.contains("女式")) {
                        femaleCount++;
                    }
                }
            }

            if (maleCount > femaleCount) {
                return "男";
            } else if (femaleCount > maleCount) {
                return "女";
            } else {
                return "未知";
            }
        }

        /**
         * 设置时间信息
         */
        private static void setTimeInfo(JSONObject result, TimeWindow window) {
            long windowEnd = window.getEnd();  // 直接从 TimeWindow 获取
            result.put("ds", dateSdf.format(new Date(windowEnd)));
            result.put("ts", windowEnd / 1000);
        }
    }

    /**
     * 第四层：数据输出层
     */
    public static class DataOutputLayer {

        /**
         * 用户画像窗口函数
         */
        public static class UserPortraitWindowFunction
                extends ProcessWindowFunction<DataAggregationLayer.UserPortraitAccumulator, String, String, TimeWindow> {

            @Override
            public void process(
                    String key,
                    Context context,
                    Iterable<DataAggregationLayer.UserPortraitAccumulator> elements,
                    Collector<String> out) throws Exception {

                DataAggregationLayer.UserPortraitAccumulator accumulator = elements.iterator().next();

                // 调用格式化层创建用户画像，传入 TimeWindow
                JSONObject userPortrait = DataFormattingLayer.createUserPortrait(accumulator, context.window());

                out.collect(userPortrait.toJSONString());
            }
        }
    }

    /**
     * 对外统一接口
     */
    public static class UserPortraitProcessor {

        public static DataAggregationLayer.UserPortraitAggregateFunction getAggregateFunction() {
            return new DataAggregationLayer.UserPortraitAggregateFunction();
        }

        public static DataOutputLayer.UserPortraitWindowFunction getWindowFunction() {
            return new DataOutputLayer.UserPortraitWindowFunction();
        }
    }
}