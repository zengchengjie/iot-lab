package com.iot.gateway.model;

/**
 * 统一数据模型 —— 解码器层将两种协议统一为此对象
 */
public class DeviceData {

    /** 消息类型 */
    public enum Type {
        /** 认证消息 */
        AUTH,
        /** 业务数据消息 */
        DATA
    }

    private Type type;
    private String deviceId;
    private String token;          // 仅 AUTH 消息使用
    private Double temperature;    // 仅 DATA 消息使用
    private Double humidity;       // 仅 DATA 消息使用
    private Double voltage;        // 仅 DATA 消息使用
    private String rawTimestamp;   // 仅 DATA 消息使用
    private String protocol;       // "json" / "binary"

    public static DeviceData createAuth(String deviceId, String token, String protocol) {
        DeviceData d = new DeviceData();
        d.type = Type.AUTH;
        d.deviceId = deviceId;
        d.token = token;
        d.protocol = protocol;
        return d;
    }

    public static DeviceData createData(String deviceId, Double temperature,
                                         Double humidity, Double voltage,
                                         String rawTimestamp, String protocol) {
        DeviceData d = new DeviceData();
        d.type = Type.DATA;
        d.deviceId = deviceId;
        d.temperature = temperature;
        d.humidity = humidity;
        d.voltage = voltage;
        d.rawTimestamp = rawTimestamp;
        d.protocol = protocol;
        return d;
    }

    // ========== Getters ==========

    public Type getType() { return type; }
    public String getDeviceId() { return deviceId; }
    public String getToken() { return token; }
    public Double getTemperature() { return temperature; }
    public Double getHumidity() { return humidity; }
    public Double getVoltage() { return voltage; }
    public String getRawTimestamp() { return rawTimestamp; }
    public String getProtocol() { return protocol; }
}
