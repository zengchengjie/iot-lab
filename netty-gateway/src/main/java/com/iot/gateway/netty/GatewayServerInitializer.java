package com.iot.gateway.netty;

import io.netty.channel.ChannelInitializer;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.timeout.IdleStateHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Netty Channel 初始化器 —— 编排 Handler 处理流水线
 * <p>
 * Pipeline 顺序：
 * 1. IdleStateHandler     —— 心跳检测（读空闲超时断开）
 * 2. LengthFieldBasedFrameDecoder —— TCP 粘包拆包
 * 3. AuthHandler           —— 设备认证（验证通过后自动移除自身）
 * 4. DataForwardHandler    —— 数据转发到 Kafka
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
                // 1. 心跳检测：60 秒未收到数据则触发 userEventTriggered
                new IdleStateHandler(idleReadSeconds, 0, 0),
                // 2. TCP 粘包拆包：前 4 字节为消息体长度（包含长度字段自身）
                new LengthFieldBasedFrameDecoder(maxFrameLength, 0, 4, 0, 4),
                // 3. 设备认证 Handler
                authHandler,
                // 4. 数据转发 Handler
                dataForwardHandler
        );
    }
}
