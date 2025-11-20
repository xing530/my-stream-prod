//package com.stream.core;
//
//import com.google.common.base.Strings;
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//
//import java.io.IOException;
//import java.util.Properties;
//
///**
// * 配置文件工具类
// * time: 2021/8/11 9:48 className: ConfigUtils.java
// *
// * @author han.zhou
// * @version 1.0.0
// */
//public final class ConfigUtils {
//    private static final Logger logger = LoggerFactory.getLogger(ConfigUtils.class);
//
//    private static Properties properties;
//
//    static {
//        try {
//            properties = new Properties();
//            properties.load(ConfigUtils.class.getClassLoader().getResourceAsStream("common-config.properties"));
//        } catch (IOException e) {
//            logger.error("加载配置文件出错, exit 1", e);
//            System.exit(1);
//        }
//    }
//
//    public static String getString(String key) {
//        // logger.info("加载配置[" + key + "]:" + value);
//        return properties.getProperty(key).trim();
//    }
//
//    public static int getInt(String key) {
//        String value = properties.getProperty(key).trim();
//        return Integer.parseInt(value);
//    }
//
//    public static int getInt(String key, int defaultValue) {
//        String value = properties.getProperty(key).trim();
//        return Strings.isNullOrEmpty(value) ? defaultValue : Integer.parseInt(value);
//    }
//
//    public static long getLong(String key) {
//        String value = properties.getProperty(key).trim();
//        return Long.parseLong(value);
//    }
//
//    public static long getLong(String key, long defaultValue) {
//        String value = properties.getProperty(key).trim();
//        return Strings.isNullOrEmpty(value) ? defaultValue : Long.parseLong(value);
//    }
//}

package com.stream.core;

import com.google.common.base.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * 配置文件工具类
 */
public final class ConfigUtils {
    private static final Logger logger = LoggerFactory.getLogger(ConfigUtils.class);

    private static Properties properties;

    static {
        properties = new Properties();
        try {
            InputStream inputStream = ConfigUtils.class.getClassLoader().getResourceAsStream("common-config.properties");
            if (inputStream != null) {
                properties.load(inputStream);
                logger.info("✅ 配置文件加载成功");
            } else {
                logger.warn("⚠️ 未找到 common-config.properties 文件，将使用默认配置或运行时设置");
            }
        } catch (IOException e) {
            logger.error("❌ 加载配置文件出错，将使用默认配置", e);
        }
    }

    public static String getString(String key) {
        String value = properties.getProperty(key);
        if (value == null) {
            logger.warn("⚠️ 配置项 {} 未找到，返回空字符串", key);
            return "";
        }
        return value.trim();
    }

    public static String getString(String key, String defaultValue) {
        String value = properties.getProperty(key);
        return Strings.isNullOrEmpty(value) ? defaultValue : value.trim();
    }

    public static int getInt(String key) {
        String value = properties.getProperty(key);
        if (value == null) {
            throw new IllegalArgumentException("配置项 " + key + " 未找到");
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("配置项 " + key + " 不是有效的整数: " + value, e);
        }
    }

    public static int getInt(String key, int defaultValue) {
        String value = properties.getProperty(key);
        if (Strings.isNullOrEmpty(value)) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            logger.warn("配置项 {} 不是有效的整数: {}，使用默认值: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    public static long getLong(String key) {
        String value = properties.getProperty(key);
        if (value == null) {
            throw new IllegalArgumentException("配置项 " + key + " 未找到");
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("配置项 " + key + " 不是有效的长整数: " + value, e);
        }
    }

    public static long getLong(String key, long defaultValue) {
        String value = properties.getProperty(key);
        if (Strings.isNullOrEmpty(value)) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            logger.warn("配置项 {} 不是有效的长整数: {}，使用默认值: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    public static boolean getBoolean(String key, boolean defaultValue) {
        String value = properties.getProperty(key);
        if (Strings.isNullOrEmpty(value)) {
            return defaultValue;
        }
        return Boolean.parseBoolean(value.trim());
    }
}