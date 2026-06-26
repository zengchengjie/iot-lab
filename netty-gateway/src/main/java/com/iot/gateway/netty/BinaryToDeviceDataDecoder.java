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
 * 自定义二进制协议解码器
 * <p>
 * 帧格式：
 * ┌─────────┬──────────────┬──────────┬──────────────┬──────────┐
 * │ 起始符  │  设备 ID     │ 数据长度 │   数据体     │  校验和  │
 * │  1字节  │   8字节      │  1字节   │   N 字节     │  1字节   │
 * │  0xAA   │ ASCII 字符串 │          │  JSON 字符串 │  异或值  │
 * │         │ 空格填充至8  │          │              │          │
 * └─────────┴──────────────┴──────────┴──────────────┴──────────┘
 * <p>
 * 设备 ID 从 JSON 数据体中提取（字段 "deviceId"），而非从头部获取，
 * 以支持长设备名如 device-101。头部 8 字节仅用于帧路由和校验。
 * <p>
 * 校验和 = 从起始符到数据体所有字节的异或值。
 */
public class BinaryToDeviceDataDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(BinaryToDeviceDataDecoder.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final int HEADER_LENGTH = 10;    // 起始符(1) + 设备ID(8) + 数据长度(1)
    private static final int CHECKSUM_LENGTH = 1;
    private static final int MIN_FRAME_LENGTH = HEADER_LENGTH + CHECKSUM_LENGTH;

    private boolean firstMessage = true;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        if (in.readableBytes() < HEADER_LENGTH) {
            return;
        }

        in.markReaderIndex();

        // 读取起始符
        byte startByte = in.readByte();
        if ((startByte & 0xFF) != 0xAA) {
            log.warn("二进制协议起始符错误: 0x{}", Integer.toHexString(startByte & 0xFF));
            ctx.close();
            return;
        }

        // 读取设备 ID（8字节，ASCII，空格填充），仅用于日志
        byte[] deviceIdBytes = new byte[8];
        in.readBytes(deviceIdBytes);
        String headerDeviceId = new String(deviceIdBytes, CharsetUtil.UTF_8).trim();

        // 读取数据长度
        int dataLength = in.readUnsignedByte();

        // 等待完整帧
        int remaining = dataLength + CHECKSUM_LENGTH;
        if (in.readableBytes() < remaining) {
            in.resetReaderIndex();
            return;
        }

        // 计算校验和（从起始符到数据体末尾）
        int checksumStart = in.readerIndex() - HEADER_LENGTH;
        int checksumEnd = checksumStart + HEADER_LENGTH + dataLength;
        byte calculatedChecksum = 0;
        for (int i = checksumStart; i < checksumEnd; i++) {
            calculatedChecksum ^= in.getByte(i);
        }

        byte receivedChecksum = in.getByte(checksumEnd);
        if (calculatedChecksum != receivedChecksum) {
            log.warn("校验和失败 [{}]，期望 0x{}，实际 0x{}",
                    headerDeviceId,
                    Integer.toHexString(calculatedChecksum & 0xFF),
                    Integer.toHexString(receivedChecksum & 0xFF));
            ctx.close();
            return;
        }

        // 跳过校验和
        in.readerIndex(checksumEnd + 1);

        // 读取 JSON 数据体
        ByteBuf dataBuf = in.retainedSlice(checksumEnd - dataLength, dataLength);
        String jsonBody = dataBuf.toString(CharsetUtil.UTF_8);
        dataBuf.release();

        log.debug("二进制解码 [{}]: {}", headerDeviceId, jsonBody);

        @SuppressWarnings("unchecked")
        Map<String, Object> fields = MAPPER.readValue(jsonBody, Map.class);

        // 从 JSON 体中提取真正的 deviceId
        String deviceId = (String) fields.get("deviceId");
        if (deviceId == null || deviceId.isBlank()) {
            deviceId = headerDeviceId;
        }

        double temperature = ((Number) fields.getOrDefault("temperature", 0.0)).doubleValue();
        double humidity    = ((Number) fields.getOrDefault("humidity", 0.0)).doubleValue();
        double voltage     = ((Number) fields.getOrDefault("voltage", 0.0)).doubleValue();

        if (firstMessage) {
            firstMessage = false;
            // 二进制协议自动认证
            out.add(DeviceData.createAuth(deviceId, "binary-auto-auth", "binary"));
        }

        out.add(DeviceData.createData(deviceId, temperature, humidity, voltage, "", "binary"));
    }
}
