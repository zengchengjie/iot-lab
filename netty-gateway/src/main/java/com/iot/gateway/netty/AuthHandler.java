package com.iot.gateway.netty;

import com.iot.gateway.model.DeviceData;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 设备认证 Handler —— 验证设备 ID 和 Token
 * <p>
 * 接收上游解码器产出的 DeviceData(AUTH) 对象进行认证。
 * 认证通过后注册到会话管理器，从 Pipeline 移除自身，后续数据消息直接到 DataForwardHandler。
 */
@ChannelHandler.Sharable
@Component
public class AuthHandler extends SimpleChannelInboundHandler<DeviceData> {

    private static final Logger log = LoggerFactory.getLogger(AuthHandler.class);

    private final DeviceSessionManager sessionManager;

    @Value("${device.auth.token}")
    private String authToken;

    @Value("${device.auth.allowed-prefix}")
    private String allowedPrefix;

    @Value("${device.auth.allowed-count:110}")
    private int allowedCount;

    public AuthHandler(DeviceSessionManager sessionManager) {
        this.sessionManager = sessionManager;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DeviceData data) {
        if (data.getType() != DeviceData.Type.AUTH) {
            log.warn("AuthHandler 收到非认证消息，断开连接");
            ctx.close();
            return;
        }

        String deviceId = data.getDeviceId();
        String token    = data.getToken();
        String protocol = data.getProtocol();

        try {
            // 验证设备 ID 格式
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

            // 二进制协议自动认证，跳过 token 校验
            boolean isBinaryAutoAuth = "binary".equals(protocol) && "binary-auto-auth".equals(token);
            if (!isBinaryAutoAuth && !authToken.equals(token)) {
                sendAuthResponse(ctx, false, "Token 验证失败");
                return;
            }

            // 认证通过：长连接设备注册到会话管理器（支持下发的令），短连接设备只绑定 channel 属性
            if (isBinaryAutoAuth) {
                // 二进制协议短连接，只需将 deviceId 绑定到 channel 属性供 DataForwardHandler 使用
                ctx.channel().attr(DeviceSessionManager.DEVICE_ID).set(deviceId);
            } else {
                sessionManager.register(deviceId, ctx.channel());
            }
            sendAuthResponse(ctx, true, "认证成功");
            ctx.pipeline().remove(this);

        } catch (Exception e) {
            log.error("认证处理异常: {}", e.getMessage());
            sendAuthResponse(ctx, false, "认证失败");
        }
    }

    /**
     * 发送认证响应给设备（格式：[4字节长度][JSON]）
     */
    private void sendAuthResponse(ChannelHandlerContext ctx, boolean success, String message) {
        try {
            String responseJson = String.format(
                    "{\"type\":\"auth_response\",\"success\":%b,\"message\":\"%s\"}",
                    success, message);
            byte[] bytes = responseJson.getBytes(CharsetUtil.UTF_8);
            ByteBuf buf = Unpooled.buffer(4 + bytes.length);
            buf.writeInt(bytes.length);
            buf.writeBytes(bytes);
            ctx.writeAndFlush(buf);
            if (!success) {
                ctx.close();
            }
        } catch (Exception e) {
            log.error("发送认证响应失败", e);
            ctx.close();
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        // 空闲事件转发给下游 DataForwardHandler 处理
        ctx.fireUserEventTriggered(evt);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("AuthHandler 异常: {}", cause.getMessage());
        ctx.close();
    }
}
