package com.stream.realtime.lululemon.flink_sql.User_portrait;

import com.stream.core.ConfigUtils;

public class test {
    public static void main(String[] args) {
        System.out.println("Kafka servers: " + ConfigUtils.getString("kafka.bootstrap.servers"));
    }
}
