package com.stream.realtime.lululemon.flink_cdc;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

public class API模型检测敏感词2 {

    private static final String QWEN_API_KEY = "sk-putptnrvjqajfhtvmoegdcurdpbjgdwtiisngvwxepdopxpg"; // 替换成你的 Key
    private static final String QWEN_ENDPOINT = "https://api.qwen.com/v1/chat/completions";
    private static final String QWEN_MODEL = "Qwen/Qwen2.5-7B-Instruct";

    public static void main(String[] args) throws Exception {
        String filePath = "data2/suspected-sensitive-words.txt";

        // 1️⃣ 读取敏感词文件
        List<String> words = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (!line.isEmpty()) words.add(line);
            }
        }

        // 2️⃣ 调用模型分析敏感词等级
        Map<String, String> wordLevels = getSensitiveWordLevels(words);

        // 3️⃣ 输出结果
        System.out.println("==== 敏感词等级映射 ====");
        for (String word : words) {
            String level = wordLevels.get(word); // 如果模型没返回，level可能为null
            System.out.println(word + " -> " + (level != null ? level : "未分类"));
        }
    }

    private static Map<String, String> getSensitiveWordLevels(List<String> words) {
        Map<String, String> result = new LinkedHashMap<>();
        if (words.isEmpty()) return result;

        try {
            // 构建 prompt
            String prompt =
                    "不用思考直接判断P0还是P1，只要你认为词表有关政治话题，色情，反动，毒品都设置为P0,然后你认为有关脏话，对线语句、地域歧视、地狱笑话都是P1\n" +
                    "词表：" + String.join("，", words);

            // 构建请求 body
            JSONObject body = new JSONObject();
            body.put("model", QWEN_MODEL);
            body.put("messages", Collections.singletonList(
                    new JSONObject() {{
                        put("role", "user");
                        put("content", prompt);
                    }}
            ));

            // 发送 HTTP POST 请求
            URL url = new URL(QWEN_ENDPOINT);
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setRequestProperty("Authorization", "Bearer " + QWEN_API_KEY);
            conn.setRequestProperty("Content-Type", "application/json");
            conn.setDoOutput(true);

            try (DataOutputStream wr = new DataOutputStream(conn.getOutputStream())) {
                wr.write(body.toJSONString().getBytes(StandardCharsets.UTF_8));
            }

            // 读取返回结果
            BufferedReader in = new BufferedReader(new InputStreamReader(conn.getInputStream()));
            String response = in.lines().collect(Collectors.joining());
            in.close();

            JSONObject jsonResp = JSON.parseObject(response);
            String content = jsonResp.getJSONArray("choices")
                    .getJSONObject(0)
                    .getJSONObject("message")
                    .getString("content");

            // 确保 content 是纯 JSON，再解析
            JSONObject parsed = JSON.parseObject(content);
            for (String key : parsed.keySet()) {
                result.put(key.trim(), parsed.getString(key).trim());
            }

        } catch (Exception e) {
            System.err.println("⚠️ 模型调用失败，敏感词等级未生成");
            e.printStackTrace();
            // 不再设置默认值，保留空值，便于后续处理
        }

        return result;
    }
}
