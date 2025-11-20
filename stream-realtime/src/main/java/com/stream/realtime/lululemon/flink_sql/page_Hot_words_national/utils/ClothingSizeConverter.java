package com.stream.realtime.lululemon.flink_sql.page_Hot_words_national.utils;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * 中国衣服尺码转换工具类
 * 将各种衣服尺码转换为对应的身高和体重范围
 */
public class ClothingSizeConverter {

    // 性别枚举
    public enum Gender {
        MALE, FEMALE, UNISEX
    }

    // 衣服类型枚举
    public enum ClothingType {
        TOPS,     // 上装
        BOTTOMS,  // 下装
        DRESSES,  // 连衣裙
        UNDERWEAR // 内衣
    }

    // 标准身高体重映射 (身高cm -> 体重kg范围)
    private static final Map<String, int[]> STANDARD_SIZE_MAP = new HashMap<>();
    private static final Map<String, int[]> INTERNATIONAL_SIZE_MAP = new HashMap<>();
    private static final Map<String, int[]> WAIST_SIZE_MAP = new HashMap<>();

    static {
        // 初始化标准尺码映射 (中国标准 GB/T 1335.1-2008)
        initializeStandardSizeMap();
        initializeInternationalSizeMap();
        initializeWaistSizeMap();
    }

    /**
     * 初始化中国标准尺码映射
     */
    private static void initializeStandardSizeMap() {
        // 上装尺码 (S/M/L/XL/XXL/XXXL) -> [最小身高, 最大身高, 最小体重, 最大体重]
        STANDARD_SIZE_MAP.put("XS", new int[]{150, 160, 40, 50});
        STANDARD_SIZE_MAP.put("S", new int[]{155, 165, 45, 55});
        STANDARD_SIZE_MAP.put("M", new int[]{160, 170, 50, 60});
        STANDARD_SIZE_MAP.put("L", new int[]{165, 175, 55, 65});
        STANDARD_SIZE_MAP.put("XL", new int[]{170, 180, 60, 70});
        STANDARD_SIZE_MAP.put("XXL", new int[]{175, 185, 65, 80});
        STANDARD_SIZE_MAP.put("XXXL", new int[]{180, 190, 75, 90});
        STANDARD_SIZE_MAP.put("XXXXL", new int[]{185, 195, 85, 100});

        // 数字尺码
        STANDARD_SIZE_MAP.put("160", new int[]{155, 165, 45, 55});
        STANDARD_SIZE_MAP.put("165", new int[]{160, 170, 50, 60});
        STANDARD_SIZE_MAP.put("170", new int[]{165, 175, 55, 65});
        STANDARD_SIZE_MAP.put("175", new int[]{170, 180, 60, 70});
        STANDARD_SIZE_MAP.put("180", new int[]{175, 185, 65, 80});
        STANDARD_SIZE_MAP.put("185", new int[]{180, 190, 75, 90});
    }

    /**
     * 初始化国际尺码映射
     */
    private static void initializeInternationalSizeMap() {
        // 国际尺码转换
        INTERNATIONAL_SIZE_MAP.put("34", new int[]{155, 165, 45, 55});
        INTERNATIONAL_SIZE_MAP.put("36", new int[]{160, 170, 50, 60});
        INTERNATIONAL_SIZE_MAP.put("38", new int[]{165, 175, 55, 65});
        INTERNATIONAL_SIZE_MAP.put("40", new int[]{170, 180, 60, 70});
        INTERNATIONAL_SIZE_MAP.put("42", new int[]{175, 185, 65, 80});
        INTERNATIONAL_SIZE_MAP.put("44", new int[]{180, 190, 75, 90});
        INTERNATIONAL_SIZE_MAP.put("46", new int[]{185, 195, 85, 100});
    }

    /**
     * 初始化腰围尺码映射
     */
    private static void initializeWaistSizeMap() {
        // 腰围尺码 (厘米) -> 对应的体重范围
        WAIST_SIZE_MAP.put("26", new int[]{45, 55});
        WAIST_SIZE_MAP.put("27", new int[]{50, 60});
        WAIST_SIZE_MAP.put("28", new int[]{55, 65});
        WAIST_SIZE_MAP.put("29", new int[]{60, 70});
        WAIST_SIZE_MAP.put("30", new int[]{65, 75});
        WAIST_SIZE_MAP.put("31", new int[]{70, 80});
        WAIST_SIZE_MAP.put("32", new int[]{75, 85});
        WAIST_SIZE_MAP.put("33", new int[]{80, 90});
        WAIST_SIZE_MAP.put("34", new int[]{85, 95});
        WAIST_SIZE_MAP.put("36", new int[]{90, 100});
    }

    /**
     * 将衣服尺码转换为身高体重信息
     *
     * @param size 尺码字符串 (如: "M", "170", "38", "L/175")
     * @param gender 性别
     * @param clothingType 衣服类型
     * @return 身高体重信息
     */
    public static SizeInfo convertSize(String size, Gender gender, ClothingType clothingType) {
        if (size == null || size.trim().isEmpty()) {
            return createDefaultSizeInfo();
        }

        String normalizedSize = normalizeSize(size.trim().toUpperCase());

        // 根据衣服类型选择不同的转换逻辑
        switch (clothingType) {
            case TOPS:
                return convertTopSize(normalizedSize, gender);
            case BOTTOMS:
                return convertBottomSize(normalizedSize, gender);
            case DRESSES:
                return convertDressSize(normalizedSize, gender);
            case UNDERWEAR:
                return convertUnderwearSize(normalizedSize, gender);
            default:
                return convertStandardSize(normalizedSize, gender);
        }
    }

    /**
     * 转换上装尺码
     */
    private static SizeInfo convertTopSize(String size, Gender gender) {
        // 尝试标准尺码
        SizeInfo result = tryStandardSize(size, gender);
        if (result != null) return result;

        // 尝试国际尺码
        result = tryInternationalSize(size, gender);
        if (result != null) return result;

        // 尝试解析组合尺码 (如: "170/92A")
        result = tryCombinedSize(size, gender);
        if (result != null) return result;

        return createDefaultSizeInfo();
    }

    /**
     * 转换下装尺码
     */
    private static SizeInfo convertBottomSize(String size, Gender gender) {
        // 首先尝试腰围尺码
        SizeInfo result = tryWaistSize(size, gender);
        if (result != null) return result;

        // 尝试标准尺码
        result = tryStandardSize(size, gender);
        if (result != null) return result;

        return createDefaultSizeInfo();
    }

    /**
     * 转换连衣裙尺码
     */
    private static SizeInfo convertDressSize(String size, Gender gender) {
        // 连衣裙通常使用标准尺码
        SizeInfo result = tryStandardSize(size, gender);
        if (result != null) return result;

        result = tryInternationalSize(size, gender);
        if (result != null) return result;

        return createDefaultSizeInfo();
    }

    /**
     * 转换内衣尺码
     */
    private static SizeInfo convertUnderwearSize(String size, Gender gender) {
        if (gender == Gender.FEMALE) {
            // 女性内衣尺码 (如: "75B", "80C")
            return tryBraSize(size);
        } else {
            // 男性内衣使用标准尺码
            return tryStandardSize(size, gender);
        }
    }

    /**
     * 尝试标准尺码转换
     */
    private static SizeInfo tryStandardSize(String size, Gender gender) {
        if (STANDARD_SIZE_MAP.containsKey(size)) {
            int[] ranges = STANDARD_SIZE_MAP.get(size);
            return createSizeInfo(ranges, size, "标准尺码", gender);
        }
        return null;
    }

    /**
     * 尝试国际尺码转换
     */
    private static SizeInfo tryInternationalSize(String size, Gender gender) {
        if (INTERNATIONAL_SIZE_MAP.containsKey(size)) {
            int[] ranges = INTERNATIONAL_SIZE_MAP.get(size);
            return createSizeInfo(ranges, size, "国际尺码", gender);
        }
        return null;
    }

    /**
     * 尝试腰围尺码转换
     */
    private static SizeInfo tryWaistSize(String size, Gender gender) {
        // 检查是否是纯数字腰围 (如: "28", "30")
        if (Pattern.matches("^\\d+$", size) && WAIST_SIZE_MAP.containsKey(size)) {
            int[] weightRange = WAIST_SIZE_MAP.get(size);
            // 根据腰围估算身高范围
            int minHeight = weightRange[0] + 110; // 简单估算
            int maxHeight = weightRange[1] + 115;

            return new SizeInfo(
                    size,
                    "腰围尺码",
                    gender,
                    minHeight,
                    maxHeight,
                    weightRange[0],
                    weightRange[1],
                    true
            );
        }
        return null;
    }

    /**
     * 尝试文胸尺码转换
     */
    private static SizeInfo tryBraSize(String size) {
        // 文胸尺码模式 (如: "75B", "80C")
        if (Pattern.matches("^\\d+[A-D]$", size)) {
            int underbust = Integer.parseInt(size.substring(0, size.length() - 1));
            String cup = size.substring(size.length() - 1);

            // 根据下胸围和罩杯估算
            int minHeight = 155;
            int maxHeight = 170;
            int minWeight = underbust - 50; // 简单估算
            int maxWeight = underbust - 40;

            // 罩杯影响体重范围
            int cupAdjustment = getCupAdjustment(cup);
            minWeight += cupAdjustment;
            maxWeight += cupAdjustment;

            return new SizeInfo(
                    size,
                    "文胸尺码",
                    Gender.FEMALE,
                    minHeight,
                    maxHeight,
                    Math.max(40, minWeight),
                    Math.min(70, maxWeight),
                    true
            );
        }
        return null;
    }

    /**
     * 尝试组合尺码转换 (如: "170/92A")
     */
    private static SizeInfo tryCombinedSize(String size, Gender gender) {
        // 组合尺码模式: 身高/胸围+体型
        if (Pattern.matches("^\\d+/\\d+[ABC]$", size)) {
            String[] parts = size.split("/");
            int height = Integer.parseInt(parts[0]);
            String bodyPart = parts[1];
            int chest = Integer.parseInt(bodyPart.substring(0, bodyPart.length() - 1));
            String bodyType = bodyPart.substring(bodyPart.length() - 1);

            // 根据身高和胸围估算体重
            int baseWeight = (int) ((height - 100) * 0.9); // 标准体重公式
            int adjustment = getBodyTypeAdjustment(bodyType);

            int minWeight = baseWeight - 5 + adjustment;
            int maxWeight = baseWeight + 5 + adjustment;

            return new SizeInfo(
                    size,
                    "组合尺码",
                    gender,
                    height - 5,
                    height + 5,
                    minWeight,
                    maxWeight,
                    true
            );
        }
        return null;
    }

    /**
     * 标准化尺码字符串
     */
    private static String normalizeSize(String size) {
        // 移除多余空格和特殊字符
        size = size.replaceAll("\\s+", "")
                .replaceAll("[（）()]", "")
                .replaceAll("码$", "");

        // 常见尺码别名统一
        switch (size) {
            case "小号": return "S";
            case "中号": return "M";
            case "大号": return "L";
            case "加大": return "XL";
            case "加加大": return "XXL";
            case "特加大": return "XXXL";
            default: return size;
        }
    }

    /**
     * 获取罩杯调整值
     */
    private static int getCupAdjustment(String cup) {
        switch (cup) {
            case "A": return -2;
            case "B": return 0;
            case "C": return 3;
            case "D": return 6;
            default: return 0;
        }
    }

    /**
     * 获取体型调整值
     */
    private static int getBodyTypeAdjustment(String bodyType) {
        switch (bodyType) {
            case "A": return -3; // 偏瘦
            case "B": return 0;  // 标准
            case "C": return 3;  // 偏胖
            default: return 0;
        }
    }

    /**
     * 创建尺码信息对象
     */
    private static SizeInfo createSizeInfo(int[] ranges, String originalSize,
                                           String sizeType, Gender gender) {
        return new SizeInfo(
                originalSize,
                sizeType,
                gender,
                ranges[0],
                ranges[1],
                ranges[2],
                ranges[3],
                true
        );
    }

    /**
     * 创建默认尺码信息
     */
    private static SizeInfo createDefaultSizeInfo() {
        return new SizeInfo(
                "未知",
                "未知",
                Gender.UNISEX,
                160,
                175,
                50,
                65,
                false
        );
    }

    /**
     * 转换标准尺码 (通用方法)
     */
    private static SizeInfo convertStandardSize(String size, Gender gender) {
        SizeInfo result = tryStandardSize(size, gender);
        if (result == null) {
            result = tryInternationalSize(size, gender);
        }
        return result != null ? result : createDefaultSizeInfo();
    }

    /**
     * 尺码信息类
     */
    public static class SizeInfo {
        private final String originalSize;    // 原始尺码
        private final String sizeType;        // 尺码类型
        private final Gender gender;          // 性别
        private final int minHeight;          // 最小身高 (cm)
        private final int maxHeight;          // 最大身高 (cm)
        private final int minWeight;          // 最小体重 (kg)
        private final int maxWeight;          // 最大体重 (kg)
        private final boolean valid;          // 是否有效转换

        public SizeInfo(String originalSize, String sizeType, Gender gender,
                        int minHeight, int maxHeight, int minWeight, int maxWeight, boolean valid) {
            this.originalSize = originalSize;
            this.sizeType = sizeType;
            this.gender = gender;
            this.minHeight = minHeight;
            this.maxHeight = maxHeight;
            this.minWeight = minWeight;
            this.maxWeight = maxWeight;
            this.valid = valid;
        }

        // Getter 方法
        public String getOriginalSize() { return originalSize; }
        public String getSizeType() { return sizeType; }
        public Gender getGender() { return gender; }
        public int getMinHeight() { return minHeight; }
        public int getMaxHeight() { return maxHeight; }
        public int getMinWeight() { return minWeight; }
        public int getMaxWeight() { return maxWeight; }
        public boolean isValid() { return valid; }

        /**
         * 获取平均身高
         */
        public int getAverageHeight() {
            return (minHeight + maxHeight) / 2;
        }

        /**
         * 获取平均体重
         */
        public int getAverageWeight() {
            return (minWeight + maxWeight) / 2;
        }

        /**
         * 获取身高范围字符串
         */
        public String getHeightRange() {
            return minHeight + "-" + maxHeight + "cm";
        }

        /**
         * 获取体重范围字符串
         */
        public String getWeightRange() {
            return minWeight + "-" + maxWeight + "kg";
        }

        @Override
        public String toString() {
            return String.format("SizeInfo{尺码=%s, 类型=%s, 性别=%s, 身高=%s, 体重=%s, 有效=%s}",
                    originalSize, sizeType, gender, getHeightRange(), getWeightRange(), valid);
        }
    }

    // 简化使用方法
    public static SizeInfo convertSize(String size) {
        return convertSize(size, Gender.UNISEX, ClothingType.TOPS);
    }

    public static SizeInfo convertSize(String size, Gender gender) {
        return convertSize(size, gender, ClothingType.TOPS);
    }

    /**
     * 测试方法
     */
    public static void main(String[] args) {
        // 测试各种尺码转换
        testSizeConversion("M", Gender.MALE, ClothingType.TOPS);
        testSizeConversion("170", Gender.FEMALE, ClothingType.DRESSES);
        testSizeConversion("38", Gender.MALE, ClothingType.TOPS);
        testSizeConversion("75B", Gender.FEMALE, ClothingType.UNDERWEAR);
        testSizeConversion("28", Gender.MALE, ClothingType.BOTTOMS);
        testSizeConversion("170/92A", Gender.MALE, ClothingType.TOPS);
        testSizeConversion("XXXL", Gender.UNISEX, ClothingType.TOPS);
    }

    private static void testSizeConversion(String size, Gender gender, ClothingType type) {
        SizeInfo info = convertSize(size, gender, type);
        System.out.println("输入: " + size + " | " + gender + " | " + type);
        System.out.println("输出: " + info);
        System.out.println("平均身高: " + info.getAverageHeight() + "cm");
        System.out.println("平均体重: " + info.getAverageWeight() + "kg");
        System.out.println("---");
    }
}