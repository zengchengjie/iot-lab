package com.iot.processor.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.WriteApi;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 设备数据消费者 —— 从 Kafka 消费设备上报数据
 * <p>
 * 处理逻辑：
 * 1. 数据校验（温度超阈值打印告警）
 * 2. 写入 InfluxDB
 * 3. 更新 Redis 缓存
 */
@Component
public class DeviceDataConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeviceDataConsumer.class);

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final InfluxDBClient influxDBClient;
    private final StringRedisTemplate redisTemplate;

    @Value("${influxdb.measurement}")
    private String measurement;

    @Value("${device.data.temperature.max:70}")
    private double tempMax;

    @Value("${device.data.temperature.min:-20}")
    private double tempMin;

    public DeviceDataConsumer(InfluxDBClient influxDBClient, StringRedisTemplate redisTemplate) {
        this.influxDBClient = influxDBClient;
        this.redisTemplate = redisTemplate;
    }

    /**
     * 消费 iot-device-data 主题的消息
     */
    @KafkaListener(
            topics = "${kafka.topic.device-data}",
            concurrency = "3"  // 3 个并发消费者线程
    )
    public void consume(String message) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> data = objectMapper.readValue(message, Map.class);

            // 兼容 EMQX 规则引擎输出格式：{"payload":"{\"deviceId\":...}"}
            String redisValue = message;
            if (data.containsKey("payload") && data.get("payload") instanceof String payloadStr) {
                data = objectMapper.readValue(payloadStr, Map.class);
                redisValue = payloadStr;
            }

            String deviceId = (String) data.get("deviceId");
            Object temperatureObj = data.get("temperature");
            Object humidityObj = data.get("humidity");
            Object voltageObj = data.get("voltage");
            String timestampStr = (String) data.get("timestamp");

            if (deviceId == null || temperatureObj == null) {
                log.warn("数据格式不完整，跳过: {}", message);
                return;
            }

            double temperature = ((Number) temperatureObj).doubleValue();
            double humidity = ((Number) humidityObj).doubleValue();
            double voltage = ((Number) voltageObj).doubleValue();

            // ========== 1. 数据校验 ==========
            if (temperature > tempMax || temperature < tempMin) {
                System.out.println("【告警】设备 " + deviceId
                        + " 温度异常: " + temperature
                        + "℃，正常范围 [" + tempMin + ", " + tempMax + "]");
            }

            // ========== 2. 写入 InfluxDB ==========
            writeToInfluxDb(deviceId, temperature, humidity, voltage, timestampStr);

            // ========== 3. 更新 Redis ==========
            updateRedis(deviceId, redisValue);

            log.debug("处理完成 [{}]: 温度={}, 湿度={}, 电压={}", deviceId, temperature, humidity, voltage);

        } catch (Exception e) {
            log.error("数据处理异常: {}", e.getMessage(),e);
        }
    }

    /**
     * 写入 InfluxDB 2.x
     */
/*    private void writeToInfluxDb(String deviceId, double temperature, double humidity,
                                  double voltage, String timestampStr) {
        // 解析时间戳，如果解析失败则使用当前时间
        Instant timestamp;
        try {
            if (timestampStr != null) {
                timestamp = LocalDateTime.parse(timestampStr, DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                        .toInstant(java.time.ZoneOffset.UTC);
            } else {
                timestamp = Instant.now();
            }
        } catch (Exception e) {
            timestamp = Instant.now();
        }

        Point point = Point.measurement(measurement)
                .addTag("deviceId", deviceId)
                .addField("temperature", temperature)
                .addField("humidity", humidity)
                .addField("voltage", voltage)
                .time(timestamp.toEpochMilli(), WritePrecision.MS);

        try (WriteApi writeApi = influxDBClient.makeWriteApi()) {
            writeApi.writePoint(point);
        }catch (Exception e){
            log.error("数据存储到influxdb异常: {}", e.getMessage(),e);
        }
    }*/

    private void writeToInfluxDb(String deviceId, double temperature, double humidity,
                                 double voltage, String timestampStr) {
        // 使用当前时间，避免时间戳解析问题
        Instant now = Instant.now();

        Point point = Point.measurement("device_metrics")
                .addTag("deviceId", deviceId)
                .addField("temperature", temperature)
                .addField("humidity", humidity)
                .addField("voltage", voltage)
                .time(now.toEpochMilli(), WritePrecision.MS);

        // 🔥 使用 writeApiBlocking 确保同步写入
        try {
            influxDBClient.getWriteApiBlocking().writePoint(point);
            log.info("✅ InfluxDB 写入成功: deviceId={}, temperature={}", deviceId, temperature);
        } catch (Exception e) {
            log.error("❌ InfluxDB 写入失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 更新 Redis 缓存，存储最新设备数据
     * key: device:{deviceId}:latest, value: 完整 JSON, TTL: 60 秒
     */
    private void updateRedis(String deviceId, String jsonMessage) {
        String redisKey = "device:" + deviceId + ":latest";
        redisTemplate.opsForValue().set(redisKey, jsonMessage, 60, TimeUnit.SECONDS);
    }
}
