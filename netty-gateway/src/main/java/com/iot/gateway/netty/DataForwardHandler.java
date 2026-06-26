package com.iot.gateway.netty;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iot.gateway.model.DeviceData;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

/**
 * 数据转发 Handler —— 将 DeviceData 序列化为 JSON 并发送到 Kafka
 * <p>
 * 此 Handler 在 AuthHandler 认证通过后生效，
 * 接收上游解码器产出的 DeviceData(DATA) 对象。
 * <p>
 * deviceId 直接从 channel 属性获取（AuthHandler 绑定），不依赖 SessionManager，
 * 以兼容二进制短连接设备（不注册到会话管理器）。
 */
@ChannelHandler.Sharable
@Component
public class DataForwardHandler extends SimpleChannelInboundHandler<DeviceData> {

    private static final Logger log = LoggerFactory.getLogger(DataForwardHandler.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final DeviceSessionManager sessionManager;

    @Value("${kafka.topic.device-data}")
    private String deviceDataTopic;

    /** 虚拟线程处理 Kafka 发送 */
    private final Executor virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public DataForwardHandler(KafkaTemplate<String, String> kafkaTemplate,
                              DeviceSessionManager sessionManager) {
        this.kafkaTemplate = kafkaTemplate;
        this.sessionManager = sessionManager;
    }

    /**
     * 从 channel 属性获取 deviceId（兼容短连接和长连接）
     */
    private String getDeviceId(ChannelHandlerContext ctx) {
        return ctx.channel().attr(DeviceSessionManager.DEVICE_ID).get();
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DeviceData data) {
        if (data.getType() != DeviceData.Type.DATA) {
            return;
        }

        String deviceId = getDeviceId(ctx);
        if (deviceId == null) {
            log.warn("未认证的设备发送数据，断开连接");
            ctx.close();
            return;
        }

        // DeviceData → JSON，包含协议来源标记
        virtualExecutor.execute(() -> {
            try {
                Map<String, Object> jsonMap = new LinkedHashMap<>();
                jsonMap.put("deviceId", data.getDeviceId());
                jsonMap.put("temperature", data.getTemperature());
                jsonMap.put("humidity", data.getHumidity());
                jsonMap.put("voltage", data.getVoltage());
                jsonMap.put("timestamp", data.getRawTimestamp() != null ? data.getRawTimestamp() : "");
                jsonMap.put("_protocol", data.getProtocol());

                String json = MAPPER.writeValueAsString(jsonMap);
                kafkaTemplate.send(deviceDataTopic, deviceId, json);
                log.debug("转发数据 [{}] -> Kafka: {}", deviceId, json);
            } catch (Exception e) {
                log.error("Kafka 发送失败 [{}]: {}", deviceId, e.getMessage());
            }
        });
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent event) {
            if (event.state() == IdleState.READER_IDLE) {
                String deviceId = getDeviceId(ctx);
                log.warn("设备读空闲超时，断开连接: {}", deviceId);
                if (deviceId != null && sessionManager.isOnline(deviceId)) {
                    sessionManager.unregister(deviceId);
                }
                ctx.close();
            }
        } else {
            ctx.fireUserEventTriggered(evt);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        // 只有长连接设备需要从会话管理器移除
        String deviceId = getDeviceId(ctx);
        if (deviceId != null && sessionManager.isOnline(deviceId)) {
            sessionManager.unregister(deviceId);
        }
        ctx.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        String deviceId = getDeviceId(ctx);
        log.error("DataForwardHandler 异常 [{}]: {}", deviceId, cause.getMessage());
        ctx.close();
    }
}
