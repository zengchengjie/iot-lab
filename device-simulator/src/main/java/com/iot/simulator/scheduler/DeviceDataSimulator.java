package com.iot.simulator.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 设备数据模拟器 —— 定时为每个设备生成随机数据并上报到 EMQX
 */
@Component
public class DeviceDataSimulator {

    private static final Logger log = LoggerFactory.getLogger(DeviceDataSimulator.class);

    private final MqttClient mqttClient;
    private final ObjectMapper objectMapper;

    /** 设备 ID 列表 */
    private final List<String> deviceIds = new ArrayList<>();

    /** 每个设备当前的温度值，用于实现平滑随机浮动 */
    private final Map<String, Double> currentTemperatures = new HashMap<>();
    private final Map<String, Double> currentHumidities = new HashMap<>();
    private final Map<String, Double> currentVoltages = new HashMap<>();

    public DeviceDataSimulator(MqttClient mqttClient,
                               @Value("${simulator.device-count:10}") int deviceCount,
                               @Value("${simulator.device-prefix:device-}") String devicePrefix) {
        this.mqttClient = mqttClient;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());

        // 初始化设备列表和初始值
        for (int i = 1; i <= deviceCount; i++) {
            String deviceId = devicePrefix + String.format("%03d", i);
            deviceIds.add(deviceId);
            currentTemperatures.put(deviceId, randomInRange(20.0, 35.0));
            currentHumidities.put(deviceId, randomInRange(40.0, 70.0));
            currentVoltages.put(deviceId, randomInRange(210.0, 240.0));
        }

        log.info("设备模拟器初始化完成，共 {} 个设备：{}", deviceCount, deviceIds);
    }

    /**
     * 每 3 秒执行一次，为每个设备生成数据并发布到 MQTT
     */
    @Scheduled(fixedRateString = "${simulator.report-interval-ms:3000}")
    public void reportDeviceData() {
        for (String deviceId : deviceIds) {
            try {
                // 生成带随机浮动的模拟数据
                double temperature = smoothValue(currentTemperatures.get(deviceId), 20.0, 35.0, 1.5);
                double humidity = smoothValue(currentHumidities.get(deviceId), 40.0, 70.0, 3.0);
                double voltage = smoothValue(currentVoltages.get(deviceId), 210.0, 240.0, 5.0);

                currentTemperatures.put(deviceId, temperature);
                currentHumidities.put(deviceId, humidity);
                currentVoltages.put(deviceId, voltage);

                // 构建数据 JSON
                Map<String, Object> data = new LinkedHashMap<>();
                data.put("deviceId", deviceId);
                data.put("temperature", Math.round(temperature * 10.0) / 10.0);
                data.put("humidity", Math.round(humidity * 10.0) / 10.0);
                data.put("voltage", Math.round(voltage * 10.0) / 10.0);
                data.put("timestamp", LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));

                String payload = objectMapper.writeValueAsString(data);

                // 发布到 MQTT 主题
                String topic = "device/" + deviceId + "/data";
                MqttMessage message = new MqttMessage(payload.getBytes());
                message.setQos(1);
                mqttClient.publish(topic, message);

                log.debug("已上报 [{}] -> {}: {}", topic, payload);

            } catch (MqttException e) {
                log.error("设备 {} 数据上报失败：{}", deviceId, e.getMessage());
            } catch (Exception e) {
                log.error("设备 {} 数据处理异常：{}", deviceId, e.getMessage());
            }
        }
    }

    /**
     * 在前值基础上随机小范围浮动，并钳制在 [min, max] 范围内
     */
    private double smoothValue(double current, double min, double max, double step) {
        double delta = ThreadLocalRandom.current().nextDouble(-step, step);
        double newValue = current + delta;
        return Math.clamp(newValue, min, max);
    }

    private double randomInRange(double min, double max) {
        return ThreadLocalRandom.current().nextDouble(min, max);
    }
}
