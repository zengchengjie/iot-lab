package com.iot.gateway.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 协议探测器 —— 根据数据包第 1 个字节判断协议类型，动态装配对应解码器到 Pipeline。
 * <p>
 * JSON 协议数据格式：[4字节报文长度][JSON数据]，首字节是长度 MSB（小消息通常为 0x00）；
 * 二进制协议首字节固定为 0xAA。因此：首字节 0xAA → 二进制，其他 → JSON。
 * <p>
 * 探测完成后自动移除自身，缓冲的剩余字节由 ByteToMessageDecoder 自动转发给下游解码器。
 */
public class ProtocolDetector extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(ProtocolDetector.class);

    /** 二进制协议首字节 */
    private static final byte BINARY_MAGIC = (byte) 0xAA;

    private final int maxFrameLength;

    public ProtocolDetector(int maxFrameLength) {
        this.maxFrameLength = maxFrameLength;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (in.readableBytes() < 1) {
            return;
        }

        // 窥视第一个字节（不移动 readerIndex）
        byte magic = in.getByte(in.readerIndex());

        if ((magic & 0xFF) == (BINARY_MAGIC & 0xFF)) {
            log.debug("协议探测 -> 自定义二进制协议 (0xAA)");
            ctx.pipeline().addAfter(ctx.name(), "binary-decoder",
                    new BinaryToDeviceDataDecoder());
        } else {
            // JSON 协议：[4字节长度][JSON 数据]，首字节是长度 MSB
            log.debug("协议探测 -> JSON over TCP");
            ctx.pipeline().addAfter(ctx.name(), "frame-decoder",
                    new LengthFieldBasedFrameDecoder(maxFrameLength, 0, 4, 0, 4));
            ctx.pipeline().addAfter(ctx.name(), "json-decoder",
                    new JsonToDeviceDataDecoder());
        }

        // 移除自身，缓冲的剩余字节由 ByteToMessageDecoder.handlerRemoved() 转发给下游
        ctx.pipeline().remove(this);
    }
}
