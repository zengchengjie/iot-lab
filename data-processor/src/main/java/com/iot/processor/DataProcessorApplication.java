package com.iot.processor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 数据业务处理器 —— 启动类
 * 消费 Kafka 中的设备数据，写入 InfluxDB 和 Redis
 */
@SpringBootApplication
public class DataProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(DataProcessorApplication.class, args);
    }
}
