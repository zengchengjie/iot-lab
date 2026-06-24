package com.iot.simulator.config;

import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * MQTT 连接配置 —— 创建与 EMQX 的连接客户端
 */
@Configuration
public class MqttConfig {

    private static final Logger log = LoggerFactory.getLogger(MqttConfig.class);

    @Value("${mqtt.broker}")
    private String broker;

    @Value("${mqtt.client-id-prefix}")
    private String clientIdPrefix;

    /**
     * 创建一个全局 MQTT 客户端，所有设备共用此连接发布消息
     */
    @Bean(destroyMethod = "close")
    public MqttClient mqttClient() throws MqttException {
        String clientId = clientIdPrefix + "server-" + System.currentTimeMillis();
        MqttClient client = new MqttClient(broker, clientId, new MemoryPersistence());

        MqttConnectOptions options = new MqttConnectOptions();
        options.setCleanSession(true);
        options.setAutomaticReconnect(true);
        options.setConnectionTimeout(10);
        options.setKeepAliveInterval(30);

        client.connect(options);
        log.info("MQTT 已连接到 Broker：{}，客户端 ID：{}", broker, clientId);
        return client;
    }
}
