package com.stream.realtime.lululemon.flink_cdc.hbase;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Base64;

public class HBasePrintExample {
    private static final String HBASE_REST_URL = "http://172.19.2.151:8070";
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) {
        try {
            // 先列出所有表
            String tables = get("/");
            System.out.println("Available tables: " + tables);
            
            // 获取特定用户数据
            String tableData = get("/user_info_base/*");
            printUserData(tableData);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static String get(String endpoint) throws Exception {
        URL url = new URL(HBASE_REST_URL + endpoint);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setRequestProperty("Accept", "application/json");

        BufferedReader reader = new BufferedReader(
                new InputStreamReader(conn.getInputStream()));

        StringBuilder response = new StringBuilder();
        String line;
        while ((line = reader.readLine()) != null) {
            response.append(line);
        }
        reader.close();

        return response.toString();
    }

    private static void printUserData(String jsonData) throws Exception {
        JsonNode root = mapper.readTree(jsonData);
        JsonNode rows = root.path("Row");

        System.out.println("=== User Info Table Data ===");
        System.out.printf("%-36s %-40s %-10s %-15s %-12s %-6s %-50s %-20s%n",
                "RowKey", "UserID", "Name", "Phone", "Birthday", "Gender", "Address", "Timestamp");
        System.out.println("==================================================================================================================================================");

        for (JsonNode row : rows) {
            String rowKey = decodeBase64(row.path("key").asText());
            String userId = "";
            String uname = "";
            String phoneNum = "";
            String birthday = "";
            String gender = "";
            String address = "";
            String ts = "";

            JsonNode cells = row.path("Cell");
            for (JsonNode cell : cells) {
                String column = decodeBase64(cell.path("column").asText());
                String value = decodeBase64(cell.path("$").asText());

                switch (column) {
                    case "basic:uname": uname = value; break;
                    case "basic:birthday": birthday = value; break;
                    case "basic:gender": gender = value; break;
                    case "contact:phone_num": phoneNum = value; break;
                    case "contact:address": address = value.length() > 45 ? value.substring(0, 45) + "..." : value; break;
                    case "ext:user_id": userId = value; break;
                    case "ext:ts": ts = value; break;
                }
            }

            System.out.printf("%-36s %-40s %-10s %-15s %-12s %-6s %-50s %-20s%n",
                    rowKey, userId, uname, phoneNum, birthday, gender, address, ts);
        }
    }

    private static String decodeBase64(String encoded) {
        try {
            byte[] decodedBytes = Base64.getDecoder().decode(encoded);
            return new String(decodedBytes, "UTF-8");
        } catch (Exception e) {
            return encoded;
        }
    }
}