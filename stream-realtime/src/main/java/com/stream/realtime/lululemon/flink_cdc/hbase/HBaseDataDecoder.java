package com.stream.realtime.lululemon.flink_cdc.hbase;

import java.util.Base64;

public class HBaseDataDecoder {
    public static void main(String[] args) {
        // 示例数据解码
        decodeSampleData();
    }
    
    public static void decodeSampleData() {
        // 解码示例行键和列数据
        String[] keys = {"MQ==", "MTA=", "MTE=", "MTI="};
        System.out.println("Row Keys:");
        for (String key : keys) {
            System.out.println("Encoded: " + key + " -> Decoded: " + new String(Base64.getDecoder().decode(key)));
        }
        
        System.out.println("\nColumn Families and Values:");
        // 解码部分列族和值
        String[][] columnsAndValues = {
            {"YmFzaWM6YmlydGhkYXk=", "MTk5OS0wMi0xMQ=="},
            {"YmFzaWM6Z2VuZGVy", "MA=="},
            {"YmFzaWM6dW5hbWU=", "6YOR5oWn5a2m"},
            {"Y29udGFjdDphZGRyZXNz", "5rKz5Y2X55yB54Sm5L2c5biC5bGx6Ziz5Yy65p2O5LiH5Lmh5rCR5Li75Y2X6Lev5p2o5bqE57qi5bmz6LaF5biC"},
            {"Y29udGFjdDpwaG9uZV9udW0=", "MTU5OTM3NzM0NDQ="}
        };
        
        for (String[] pair : columnsAndValues) {
            String column = pair[0];
            String value = pair[1];
            System.out.println("Column Encoded: " + column + " -> Decoded: " + new String(Base64.getDecoder().decode(column)));
            System.out.println("Value Encoded: " + value + " -> Decoded: " + new String(Base64.getDecoder().decode(value)));
            System.out.println("---");
        }
    }
}