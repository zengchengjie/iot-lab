package com.iot.gateway.netty;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iot.gateway.model.DeviceData;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * JSON 协议解码器 —— 将经过 LengthFieldBasedFrameDecoder 拆包后的 ByteBuf
 * 解析为统一的 DeviceData 对象。
 * <p>
 * 第一条消息为认证消息：{"deviceId":"device-001","token":"iot2026"}
 * 后续消息为数据消息：{"deviceId":"device-001","temperature":25.6,"humidity":60.2,"voltage":220.5}
 */
public class JsonToDeviceDataDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(JsonToDeviceDataDecoder.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private boolean firstMessage = true;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        String json = in.toString(CharsetUtil.UTF_8);
        log.debug("JSON 解码: {}", json);

        @SuppressWarnings("unchecked")
        Map<String, Object> map = MAPPER.readValue(json, Map.class);

        String deviceId = (String) map.get("deviceId");
        if (deviceId == null) {
            log.warn("JSON 消息缺少 deviceId，丢弃");
            return;
        }

        if (firstMessage) {
            firstMessage = false;
            String token = map.getOrDefault("token", "").toString();
            out.add(DeviceData.createAuth(deviceId, token, "json"));
        } else {
            double temperature = ((Number) map.getOrDefault("temperature", 0.0)).doubleValue();
            double humidity    = ((Number) map.getOrDefault("humidity", 0.0)).doubleValue();
            double voltage     = ((Number) map.getOrDefault("voltage", 0.0)).doubleValue();
            String timestamp   = (String) map.getOrDefault("timestamp", "");
            out.add(DeviceData.createData(deviceId, temperature, humidity, voltage, timestamp, "json"));
        }
    }
}
