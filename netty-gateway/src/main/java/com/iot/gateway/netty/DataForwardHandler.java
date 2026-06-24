package com.iot.gateway.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

/**
 * 数据转发 Handler —— 将设备上报的 JSON 数据发送到 Kafka
 * <p>
 * 此 Handler 在 AuthHandler 认证通过后生效，
 * 接收到的数据已经是经过 LengthFieldBasedFrameDecoder 拆包后的完整 ByteBuf。
 */
@ChannelHandler.Sharable
@Component
public class DataForwardHandler extends SimpleChannelInboundHandler<ByteBuf> {

    private static final Logger log = LoggerFactory.getLogger(DataForwardHandler.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final DeviceSessionManager sessionManager;

    @Value("${kafka.topic.device-data}")
    private String deviceDataTopic;

    /**
     * 使用虚拟线程处理 Kafka 发送（Java 21 虚拟线程优化）
     */
    private final Executor virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public DataForwardHandler(KafkaTemplate<String, String> kafkaTemplate,
                              DeviceSessionManager sessionManager) {
        this.kafkaTemplate = kafkaTemplate;
        this.sessionManager = sessionManager;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
        String json = msg.toString(CharsetUtil.UTF_8);
        String deviceId = sessionManager.getDeviceId(ctx.channel());

        if (deviceId == null) {
            log.warn("未认证的设备发送数据，断开连接");
            ctx.close();
            return;
        }

        // 使用虚拟线程异步发送到 Kafka，不阻塞 Netty 的 I/O 线程
        virtualExecutor.execute(() -> {
            try {
                kafkaTemplate.send(deviceDataTopic, deviceId, json);
                log.debug("转发数据 [{}] -> Kafka topic {}: {}", deviceId, deviceDataTopic, json);
            } catch (Exception e) {
                log.error("Kafka 发送失败 [{}]: {}", deviceId, e.getMessage());
            }
        });
    }

    /**
     * 捕获 IdleState 事件：读空闲超时断开连接
     */
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent event) {
            if (event.state() == IdleState.READER_IDLE) {
                String deviceId = sessionManager.getDeviceId(ctx.channel());
                log.warn("设备读空闲超时，断开连接: {}", deviceId);
                sessionManager.unregister(deviceId);
                ctx.close();
            }
        } else {
            ctx.fireUserEventTriggered(evt);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        String deviceId = sessionManager.getDeviceId(ctx.channel());
        if (deviceId != null) {
            sessionManager.unregister(deviceId);
        }
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        String deviceId = sessionManager.getDeviceId(ctx.channel());
        log.error("DataForwardHandler 异常 [{}]: {}", deviceId, cause.getMessage());
        ctx.close();
    }
}
