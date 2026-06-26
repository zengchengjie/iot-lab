package com.iot.gateway.netty;

import io.netty.channel.ChannelInitializer;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Netty Channel 初始化器 —— 编排 Handler 处理流水线
 * <p>
 * Pipeline 顺序：
 * 1. IdleStateHandler   —— 心跳检测（读空闲超时断开）
 * 2. ProtocolDetector    —— 协议探测器，动态装配解码器
 * 3. AuthHandler         —— 设备认证（接收 DeviceData）
 * 4. DataForwardHandler  —— 数据转发到 Kafka（接收 DeviceData）
 */
@Component
public class GatewayServerInitializer extends ChannelInitializer<SocketChannel> {

    private final AuthHandler authHandler;
    private final DataForwardHandler dataForwardHandler;

    @Value("${netty.gateway.idle-read-seconds:60}")
    private int idleReadSeconds;

    @Value("${netty.gateway.max-frame-length:1048576}")
    private int maxFrameLength;

    public GatewayServerInitializer(AuthHandler authHandler, DataForwardHandler dataForwardHandler) {
        this.authHandler = authHandler;
        this.dataForwardHandler = dataForwardHandler;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ch.pipeline().addLast(
                // 1. 心跳检测
                new IdleStateHandler(idleReadSeconds, 0, 0),
                // 2. 协议探测器（首字节识别后动态装配解码器）
                new ProtocolDetector(maxFrameLength),
                // 3. 设备认证（接收 DeviceData）
                authHandler,
                // 4. 数据转发（接收 DeviceData）
                dataForwardHandler
        );
    }
}
