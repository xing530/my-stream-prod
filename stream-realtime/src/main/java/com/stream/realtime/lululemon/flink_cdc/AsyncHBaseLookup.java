package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.Calendar;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class AsyncHBaseLookup extends RichAsyncFunction<JSONObject, JSONObject> {

    private static final Logger LOG = LoggerFactory.getLogger(AsyncHBaseLookup.class);
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final SimpleDateFormat birthdayFormat = new SimpleDateFormat("yyyy-MM-dd");

    private transient ExecutorService executorService;
    private final String tableName;
    private final String hbaseRestUrl;

    public AsyncHBaseLookup(String tableName) {
        this.tableName = tableName;
        this.hbaseRestUrl = "http://172.19.2.151:8070";
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // 初始化线程池 - 根据CPU核心数动态调整
        int poolSize = Runtime.getRuntime().availableProcessors() * 2;
        executorService = Executors.newFixedThreadPool(poolSize);
        LOG.info("AsyncHBaseLookup initialized with table: {}, REST URL: {}, thread pool size: {}", tableName, hbaseRestUrl, poolSize);
    }

    @Override
    public void asyncInvoke(final JSONObject inputJson, final ResultFuture<JSONObject> resultFuture) {
        if (inputJson == null) {
            LOG.warn("Received null input, skipping.");
            resultFuture.complete(Collections.emptyList());
            return;
        }

        // 使用 userid 而不是 user_id
        final String userId = inputJson.getString("userid");
        if (userId == null || userId.isEmpty()) {
            LOG.warn("Missing userid, skipping.");
            resultFuture.complete(Collections.singletonList(inputJson));
            return;
        }

        CompletableFuture.supplyAsync(() -> {
            try {
                LOG.debug("Attempting to query HBase REST API for userid: {}", userId);

                // 构造过滤器查询，通过ext:user_id字段查找匹配的数据
                String filter = "SingleColumnValueFilter('ext','user_id',=,'binary:" + userId + "')";
                String endpoint = "/" + tableName + "/*?filter=" + URLEncoder.encode(filter, "UTF-8");

                URL url = new URL(hbaseRestUrl + endpoint);
                HttpURLConnection conn = (HttpURLConnection) url.openConnection();
                conn.setRequestMethod("GET");
                conn.setRequestProperty("Accept", "application/json");
                conn.setConnectTimeout(5000);
                conn.setReadTimeout(10000);

                int responseCode = conn.getResponseCode();

                if (responseCode == 200) {
                    BufferedReader reader = new BufferedReader(
                            new InputStreamReader(conn.getInputStream(), "UTF-8"));
                    StringBuilder response = new StringBuilder();
                    String line;
                    while ((line = reader.readLine()) != null) {
                        response.append(line);
                    }
                    reader.close();
                    return response.toString();
                } else {
                    LOG.warn("HTTP request failed with code: {} for userid: {}", responseCode, userId);
                    return null;
                }
            } catch (Exception e) {
                LOG.error("HBase REST API query failed for userid: " + userId, e);
                throw new RuntimeException("HBase REST API query failed for userid: " + userId, e);
            }
        }, executorService).thenAccept(restResponse -> {
            try {
                if (restResponse != null && !restResponse.isEmpty()) {
                    LOG.debug("Successfully retrieved data from HBase REST API for userid: {}", userId);

                    // 解析REST API响应
                    JsonNode root = mapper.readTree(restResponse);
                    JsonNode rows = root.path("Row");

                    if (rows.isArray() && rows.size() > 0) {
                        // 使用第一个匹配的结果
                        JsonNode row = rows.get(0);
                        JsonNode cells = row.path("Cell");

                        String uname = null;
                        String birthday = null;
                        String gender = null;
                        String phoneNum = null;
                        String address = null;
                        String hbaseUserId = null;
                        String timestamp = null;
                        String rowKey = decodeBase64(row.path("key").asText());

                        for (JsonNode cell : cells) {
                            String column = decodeBase64(cell.path("column").asText());
                            String value = decodeBase64(cell.path("$").asText());

                            switch (column) {
                                case "basic:uname": uname = value; break;
                                case "basic:birthday": birthday = value; break;
                                case "basic:gender": gender = value; break;
                                case "contact:phone_num": phoneNum = value; break;
                                case "contact:address": address = value; break;
                                case "ext:user_id": hbaseUserId = value; break;
                                case "ext:ts": timestamp = value; break;
                            }
                        }

                        // 创建用户基础信息，合并到 user_base_info 字段
                        JSONObject userBaseInfo = inputJson.getJSONObject("user_base_info");
                        if (userBaseInfo == null) {
                            userBaseInfo = new JSONObject();
                        }

                        // 确保所有字段都正确设置
                        if (uname != null) {
                            userBaseInfo.put("uname", uname);
                            inputJson.put("username", uname);
                        }
                        if (birthday != null) {
                            userBaseInfo.put("birthday", birthday);
                            // 计算年龄年代
                            String ageGeneration = calculateAgeGeneration(birthday);
                            if (ageGeneration != null) {
                                userBaseInfo.put("age", ageGeneration);
                            }
                            // 计算星座
                            String constellation = calculateConstellation(birthday);
                            if (constellation != null) {
                                userBaseInfo.put("constellation", constellation);
                            }
                        }
                        if (gender != null) {
                            // 转换性别格式：0=女，1=男，其他情况保持原值
                            String genderStr;
                            if ("1".equals(gender)) {
                                genderStr = "男";
                            } else if ("0".equals(gender)) {
                                genderStr = "女";
                            } else {
                                genderStr = gender; // 保持原值
                            }
                            userBaseInfo.put("gender", genderStr);
                        }
                        if (phoneNum != null) userBaseInfo.put("phone_num", phoneNum);
                        if (address != null) userBaseInfo.put("address", address);

                        inputJson.put("user_base_info", userBaseInfo);

                        LOG.info("Successfully enriched user data from HBase for userid: {}, data: {}", userId, userBaseInfo.toJSONString());
                    } else {
                        LOG.debug("No matching user found in HBase for userid: {}", userId);
                        // 即使没有找到数据，也设置用户基础信息结构
                        if (inputJson.getJSONObject("user_base_info") == null) {
                            inputJson.put("user_base_info", new JSONObject());
                        }
                    }
                } else {
                    LOG.debug("Empty or null response from HBase REST API for userid: {}", userId);
                    // 即使响应为空，也确保有基础结构
                    if (inputJson.getJSONObject("user_base_info") == null) {
                        inputJson.put("user_base_info", new JSONObject());
                    }
                }

                resultFuture.complete(Collections.singletonList(inputJson));
            } catch (Exception e) {
                LOG.error("Error processing HBase REST API result for userid: {}", userId, e);
                // 发生异常时确保有基础结构
                if (inputJson.getJSONObject("user_base_info") == null) {
                    inputJson.put("user_base_info", new JSONObject());
                }
                resultFuture.complete(Collections.singletonList(inputJson));
            }
        }).exceptionally(throwable -> {
            LOG.error("HBase async lookup failed for userid: {}", userId, throwable);
            // 查询失败时确保有基础结构
            if (inputJson.getJSONObject("user_base_info") == null) {
                inputJson.put("user_base_info", new JSONObject());
            }
            resultFuture.complete(Collections.singletonList(inputJson));
            return null;
        });
    }

    /**
     * 根据生日计算年龄年代
     */
    private String calculateAgeGeneration(String birthday) {
        try {
            Date birthDate = birthdayFormat.parse(birthday);
            Calendar cal = Calendar.getInstance();
            cal.setTime(birthDate);
            int birthYear = cal.get(Calendar.YEAR);

            if (birthYear >= 2020) return "20后";
            else if (birthYear >= 2010) return "10后";
            else if (birthYear >= 2000) return "00后";
            else if (birthYear >= 1990) return "90后";
            else if (birthYear >= 1980) return "80后";
            else if (birthYear >= 1970) return "70后";
            else if (birthYear >= 1960) return "60后";
            else if (birthYear >= 1950) return "50后";
            else if (birthYear >= 1940) return "40后";
            else if (birthYear >= 1930) return "30后";
            else if (birthYear >= 1920) return "20后";
            else return "其他";

        } catch (ParseException e) {
            LOG.warn("Invalid birthday format: {}, cannot calculate age generation", birthday);
            return null;
        }
    }

    /**
     * 根据生日计算星座
     */
    private String calculateConstellation(String birthday) {
        try {
            Date birthDate = birthdayFormat.parse(birthday);
            Calendar cal = Calendar.getInstance();
            cal.setTime(birthDate);
            int month = cal.get(Calendar.MONTH) + 1; // Calendar.MONTH 从0开始
            int day = cal.get(Calendar.DAY_OF_MONTH);

            return getConstellation(month, day);

        } catch (ParseException e) {
            LOG.warn("Invalid birthday format: {}, cannot calculate constellation", birthday);
            return null;
        }
    }

    /**
     * 根据月份和日期获取星座
     */
    private String getConstellation(int month, int day) {
        if ((month == 3 && day >= 21) || (month == 4 && day <= 19)) return "白羊座";
        else if ((month == 4 && day >= 20) || (month == 5 && day <= 20)) return "金牛座";
        else if ((month == 5 && day >= 21) || (month == 6 && day <= 21)) return "双子座";
        else if ((month == 6 && day >= 22) || (month == 7 && day <= 22)) return "巨蟹座";
        else if ((month == 7 && day >= 23) || (month == 8 && day <= 22)) return "狮子座";
        else if ((month == 8 && day >= 23) || (month == 9 && day <= 22)) return "处女座";
        else if ((month == 9 && day >= 23) || (month == 10 && day <= 23)) return "天秤座";
        else if ((month == 10 && day >= 24) || (month == 11 && day <= 22)) return "天蝎座";
        else if ((month == 11 && day >= 23) || (month == 12 && day <= 21)) return "射手座";
        else if ((month == 12 && day >= 22) || (month == 1 && day <= 19)) return "摩羯座";
        else if ((month == 1 && day >= 20) || (month == 2 && day <= 18)) return "水瓶座";
        else if ((month == 2 && day >= 19) || (month == 3 && day <= 20)) return "双鱼座";
        else return "未知";
    }

    private static String decodeBase64(String encoded) {
        try {
            if (encoded == null || encoded.isEmpty()) {
                return encoded;
            }
            byte[] decodedBytes = Base64.getDecoder().decode(encoded);
            return new String(decodedBytes, "UTF-8");
        } catch (Exception e) {
            LOG.warn("Error decoding Base64 string: {}", encoded, e);
            return encoded;
        }
    }

    @Override
    public void timeout(JSONObject inputJson, ResultFuture<JSONObject> resultFuture) {
        String userId = (inputJson != null) ? inputJson.getString("userid") : "unknown";
        LOG.warn("Async lookup timeout for userid: {}", userId);
        // 超时时确保有基础结构
        if (inputJson.getJSONObject("user_base_info") == null) {
            inputJson.put("user_base_info", new JSONObject());
        }
        resultFuture.complete(Collections.singletonList(inputJson));
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (executorService != null) {
            executorService.shutdown();
        }
        LOG.info("AsyncHBaseLookup resources released");
    }
}