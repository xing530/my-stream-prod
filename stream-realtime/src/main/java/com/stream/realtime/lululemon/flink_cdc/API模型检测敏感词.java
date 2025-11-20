
package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

public class API模型检测敏感词 {

    private static final String QWEN_API_KEY = "YOUR_QWEN_API_KEY"; // 替换成你的 Key
    private static final String QWEN_ENDPOINT = "https://api.qwen.com/v1/chat/completions";
    private static final String QWEN_MODEL = "qwen-chat-moderation-1.0";

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 1000));

        // 示例：这里用 fromElements 模拟数据
        DataStream<String> sourceStream = env.fromElements(
                "{\"user_id\":1,\"order_id\":101,\"comment\":\"这个评论里有敏感词\",\"sensitive_words\":[\"政治迫害\",\"淫肉\"]}",
                "{\"user_id\":2,\"order_id\":102,\"comment\":\"普通评论，无敏感词\",\"sensitive_words\":[]}"
        );

        DataStream<String> processedStream = sourceStream.process(new ProcessFunction<String, String>() {
            @Override
            public void processElement(String json, Context ctx, Collector<String> out) throws Exception {
                JSONObject obj = JSON.parseObject(json);

                String comment = obj.getString("comment");
                if (comment == null) comment = "";

                List<String> matchedWords = obj.getJSONArray("sensitive_words") != null ?
                        obj.getJSONArray("sensitive_words").toJavaList(String.class) :
                        Collections.emptyList();

                Map<String, String> wordLevels = getSensitiveWordLevels(matchedWords);

                String processedComment = comment;
                String highestLevel = "P2"; // 默认等级 P2
                for (Map.Entry<String, String> e : wordLevels.entrySet()) {
                    String word = e.getKey();
                    String level = e.getValue();
                    processedComment = processedComment.replace(word, "****");

                    if (level.equals("P0")) highestLevel = "P0";
                    else if (level.equals("P1") && highestLevel.equals("P2")) highestLevel = "P1";
                }

                JSONObject result = new JSONObject();
                result.put("user_id", obj.getString("user_id"));
                result.put("order_id", obj.getString("order_id"));
                result.put("original_comment", comment);
                result.put("processed_comment", processedComment);
                result.put("sensitive_words", matchedWords);
                result.put("sensitive_level", highestLevel);

                out.collect(result.toJSONString());
                System.out.println("✅ 输出：" + result);
            }
        });

        processedStream.print();

        env.execute("Flink Sensitive Words Processing");
    }

    private static Map<String, String> getSensitiveWordLevels(List<String> words) {
        Map<String, String> result = new LinkedHashMap<>();
        if (words.isEmpty()) return result;

        try {
            String prompt = "请将以下敏感词按规则分类为 P0/P1/P2（返回 JSON 格式）：\n" +
                    "规则：政治敏感、色情敏感、反动、毒品 → P0；脏话、对线语句、地域歧视、地狱笑话 → P1；其他 → P2。\n" +
                    "词表：" + String.join("，", words);

            JSONObject body = new JSONObject();
            body.put("model", QWEN_MODEL);
            body.put("messages", Collections.singletonList(
                    new JSONObject() {{
                        put("role", "user");
                        put("content", prompt);
                    }}
            ));

            URL url = new URL(QWEN_ENDPOINT);
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setRequestProperty("Authorization", "Bearer " + QWEN_API_KEY);
            conn.setRequestProperty("Content-Type", "application/json");
            conn.setDoOutput(true);

            try (DataOutputStream wr = new DataOutputStream(conn.getOutputStream())) {
                wr.write(body.toJSONString().getBytes(StandardCharsets.UTF_8));
            }

            BufferedReader in = new BufferedReader(new InputStreamReader(conn.getInputStream()));
            String response = in.lines().collect(Collectors.joining());
            in.close();

            JSONObject jsonResp = JSON.parseObject(response);
            String content = jsonResp.getJSONArray("choices")
                    .getJSONObject(0)
                    .getJSONObject("message")
                    .getString("content");

            JSONObject parsed = JSON.parseObject(content);
            for (String key : parsed.keySet()) {
                result.put(key, parsed.getString(key));
            }

        } catch (Exception e) {
            // 出现异常时，全部默认 P2
            for (String w : words) result.put(w, "P2");
            e.printStackTrace();
        }
        return result;
    }
}






