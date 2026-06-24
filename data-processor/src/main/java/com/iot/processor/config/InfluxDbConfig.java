package com.iot.processor.config;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * InfluxDB 2.x 客户端配置
 */
@Configuration
public class InfluxDbConfig {

    @Value("${influxdb.url}")
    private String url;

    @Value("${influxdb.token:}")
    private String token;

    @Value("${influxdb.org:}")
    private String org;

    @Value("${influxdb.bucket}")
    private String bucket;

    @Bean
    public InfluxDBClient influxDBClient() {
        // token 为空时使用空字符数组；org 为空时使用空字符串
        char[] tokenChars = (token == null || token.isBlank()) ? new char[0] : token.toCharArray();
        String orgStr = (org == null || org.isBlank()) ? "" : org;
        return InfluxDBClientFactory.create(url, tokenChars, orgStr, bucket);
    }
}
