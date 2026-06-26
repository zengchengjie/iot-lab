package com.iot.gateway.netty;

import io.netty.channel.Channel;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 设备会话管理器 —— 维护在线设备 ID 与 Netty Channel 的映射
 * 支持下发指令到指定设备
 */
@Component
public class DeviceSessionManager {

    private static final Logger log = LoggerFactory.getLogger(DeviceSessionManager.class);

    /** Channel 属性 key，用于将设备 ID 绑定到 Channel */
    public static final AttributeKey<String> DEVICE_ID = AttributeKey.valueOf("deviceId");

    /** 在线设备映射表：deviceId -> Channel */
    private final ConcurrentHashMap<String, Channel> onlineDevices = new ConcurrentHashMap<>();

    /**
     * 设备上线，注册会话。若设备重复登录则关闭旧连接
     */
    public void register(String deviceId, Channel channel) {
        Channel old = onlineDevices.put(deviceId, channel);
        if (old != null && old.isActive()) {
            log.warn("设备 {} 重复登录，关闭旧连接", deviceId);
            old.close();
        }
        // 将设备 ID 绑定到 Channel 属性，方便后续查找
        channel.attr(DEVICE_ID).set(deviceId);
        log.debug("设备上线 [{}]，当前在线设备数：{}", deviceId, onlineDevices.size());
    }

    /**
     * 设备下线，移除会话
     */
    public void unregister(String deviceId) {
        onlineDevices.remove(deviceId);
        log.debug("设备下线 [{}]，当前在线设备数：{}", deviceId, onlineDevices.size());
    }

    /**
     * 根据 Channel 查找设备 ID
     */
    public String getDeviceId(Channel channel) {
        return channel.attr(DEVICE_ID).get();
    }

    /**
     * 向指定设备下发指令（透传字符串）
     */
    public boolean sendCommand(String deviceId, String command) {
        Channel channel = onlineDevices.get(deviceId);
        if (channel != null && channel.isActive()) {
            channel.writeAndFlush(command);
            return true;
        }
        return false;
    }

    /** 获取在线设备数 */
    public int onlineCount() {
        return onlineDevices.size();
    }

    /** 判断设备是否在线 */
    public boolean isOnline(String deviceId) {
        return onlineDevices.containsKey(deviceId);
    }
}
