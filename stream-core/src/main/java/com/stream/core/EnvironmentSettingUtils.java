package com.stream.core;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;

import java.util.concurrent.TimeUnit;

/**
 * 环境参数设置工具类
 */
public final class EnvironmentSettingUtils {

    // 临时解决方案：直接定义配置值，避免依赖 ConfigUtils
    private static final String LOCAL_CHECKPOINT_PATH = "file:///C:/tmp/flink-checkpoints";

    /**
     * 默认参数设置
     */
    public static void defaultParameter(StreamExecutionEnvironment env) {
        // 开启 checkpoint
        env.enableCheckpointing(1000 * 30);

        // 设置状态后端为 RocksDB
        env.setStateBackend(new EmbeddedRocksDBStateBackend());

        CheckpointConfig config = env.getCheckpointConfig();
        config.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // 使用本地文件系统路径
        config.setCheckpointStorage(new FileSystemCheckpointStorage(LOCAL_CHECKPOINT_PATH));

        config.setCheckpointTimeout(10 * 60 * 1000);
        config.setMinPauseBetweenCheckpoints(500);
        config.setMaxConcurrentCheckpoints(1);
        config.setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        config.setTolerableCheckpointFailureNumber(3);

        // 修复：只设置一个重启策略
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 10000L));
    }

    /**
     * 本地开发环境参数设置
     */
    public static void localDevelopmentParameter(StreamExecutionEnvironment env) {
        // 开启 checkpoint
        env.enableCheckpointing(1000 * 30);

        // 设置状态后端为 RocksDB
        env.setStateBackend(new EmbeddedRocksDBStateBackend());

        CheckpointConfig config = env.getCheckpointConfig();
        config.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

        // 使用本地文件系统
        config.setCheckpointStorage(new FileSystemCheckpointStorage(LOCAL_CHECKPOINT_PATH));

        config.setCheckpointTimeout(5 * 60 * 1000); // 本地测试可以缩短超时时间
        config.setMinPauseBetweenCheckpoints(500);
        config.setMaxConcurrentCheckpoints(1);
        config.setTolerableCheckpointFailureNumber(2);

        // 简化重启策略用于本地开发
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(2, 5000L));
    }

    public static Configuration getMinioConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set("fs.s3a.access.key", "NbX7zbq05FI0pvuRMFUy");
        configuration.set("fs.s3a.secret.key", "MX6yFEaajlsyPAnG6BUZB6FAGReLnJGCc8qAUZ5U");
        return configuration;
    }
}
