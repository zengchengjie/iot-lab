package com.iot.gateway.netty;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * 设备认证 Handler —— 验证设备 ID 和 Token
 * <p>
 * 设备连接后的第一条消息必须是认证消息，格式：
 * {"deviceId":"device-001","token":"iot2026"}
 * <p>
 * 认证通过后将设备注册到会话管理器，并从 Pipeline 中移除自身；
 * 后续数据消息直接透传给 DataForwardHandler。
 * 认证失败直接断开连接。
 */
@ChannelHandler.Sharable
@Component
public class AuthHandler extends SimpleChannelInboundHandler<ByteBuf> {

    private static final Logger log = LoggerFactory.getLogger(AuthHandler.class);

    private final ObjectMapper objectMapper = new ObjectMapper();

    private final DeviceSessionManager sessionManager;

    @Value("${device.auth.token}")
    private String authToken;

    @Value("${device.auth.allowed-prefix}")
    private String allowedPrefix;

    @Value("${device.auth.allowed-count:10}")
    private int allowedCount;

    public AuthHandler(DeviceSessionManager sessionManager) {
        this.sessionManager = sessionManager;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
        String json = msg.toString(CharsetUtil.UTF_8);
        log.debug("收到认证请求: {}", json);

        try {
            @SuppressWarnings("unchecked")
            Map<String, String> authMap = objectMapper.readValue(json, Map.class);

            String deviceId = authMap.get("deviceId");
            String token = authMap.get("token");

            // 验证设备 ID 格式：device-001 ~ device-010
            if (deviceId == null || !deviceId.startsWith(allowedPrefix)) {
                sendAuthResponse(ctx, false, "无效的设备 ID 格式");
                return;
            }

            // 提取编号并验证范围
            String numPart = deviceId.substring(allowedPrefix.length());
            int deviceNum = Integer.parseInt(numPart);
            if (deviceNum < 1 || deviceNum > allowedCount) {
                sendAuthResponse(ctx, false, "设备编号超出范围 (1-" + allowedCount + ")");
                return;
            }

            // 验证 token
            if (!authToken.equals(token)) {
                sendAuthResponse(ctx, false, "Token 验证失败");
                return;
            }

            // 认证通过：注册会话，移除自身，透传后续消息
            sessionManager.register(deviceId, ctx.channel());
            sendAuthResponse(ctx, true, "认证成功");

            // 认证完成后从 Pipeline 移除自身，后续消息直接到 DataForwardHandler
            ctx.pipeline().remove(this);

        } catch (NumberFormatException e) {
            sendAuthResponse(ctx, false, "设备编号格式错误");
        } catch (Exception e) {
            log.error("认证处理异常: {}", e.getMessage());
            sendAuthResponse(ctx, false, "认证消息格式错误");
        }
    }

    /**
     * 发送认证响应给设备
     */
    private void sendAuthResponse(ChannelHandlerContext ctx, boolean success, String message) {
        try {
            String responseJson = objectMapper.writeValueAsString(
                    Map.of("type", "auth_response", "success", success, "message", message)
            );
            byte[] responseBytes = responseJson.getBytes(CharsetUtil.UTF_8);
            // 前 4 字节放长度
            ByteBuf buf = Unpooled.buffer(4 + responseBytes.length);
            buf.writeInt(responseBytes.length);
            buf.writeBytes(responseBytes);
            ctx.writeAndFlush(buf);

            if (!success) {
                // 认证失败，断开连接
                ctx.close();
            }
        } catch (Exception e) {
            log.error("发送认证响应失败", e);
            ctx.close();
        }
    }

    /**
     * 捕获 IdleState 事件：读空闲超时断开连接
     */
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent event) {
            if (event.state() == IdleState.READER_IDLE) {
                log.warn("设备认证阶段读空闲超时，断开连接: {}", ctx.channel().remoteAddress());
                ctx.close();
            }
        } else {
            ctx.fireUserEventTriggered(evt);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("AuthHandler 异常: {}", cause.getMessage());
        ctx.close();
    }
}
