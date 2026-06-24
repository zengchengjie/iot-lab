package com.iot.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Netty TCP 网关 —— 启动类
 * 负责接收设备 TCP 连接，完成认证、心跳检测、数据转发到 Kafka
 */
@SpringBootApplication
public class NettyGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(NettyGatewayApplication.class, args);
    }
}
