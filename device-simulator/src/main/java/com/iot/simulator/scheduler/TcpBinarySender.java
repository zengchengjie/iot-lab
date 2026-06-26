package com.iot.simulator.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * TCP 二进制协议发送器 —— 使用 Java Socket 直连 Netty 网关（8888 端口）
 * <p>
 * 模拟 device-101 ~ device-110 共 10 个设备，每 3 秒通过自定义二进制协议上报数据。
 * 与 DeviceDataSimulator (MQTT) 并行运行，互不干扰。
 * <p>
 * 二进制帧格式：
 * ┌─────────┬──────────────┬──────────┬──────────────┬──────────┐
 * │ 起始符  │  设备 ID     │ 数据长度 │   数据体     │  校验和  │
 * │  1字节  │   8字节      │  1字节   │   N 字节     │  1字节   │
 * │  0xAA   │ ASCII 字符串 │          │  JSON 字符串 │  异或值  │
 * │         │ 空格填充至8  │          │              │          │
 * └─────────┴──────────────┴──────────┴──────────────┴──────────┘
 */
@Component
public class TcpBinarySender {

    private static final Logger log = LoggerFactory.getLogger(TcpBinarySender.class);

    private final ObjectMapper objectMapper = new ObjectMapper();

    // ========== TCP 网关配置 ==========

    @Value("${tcp.gateway.host:localhost}")
    private String host;

    @Value("${tcp.gateway.port:8888}")
    private int port;

    @Value("${tcp.gateway.enabled:true}")
    private boolean enabled;

    // ========== 模拟参数 ==========

    @Value("${tcp.simulator.device-count:10}")
    private int deviceCount;

    @Value("${tcp.simulator.device-prefix:device-}")
    private String devicePrefix;

    @Value("${tcp.simulator.device-start-id:101}")
    private int deviceStartId;

    @Value("${tcp.simulator.report-interval-ms:3000}")
    private long reportIntervalMs;

    /** 设备 ID 列表（device-101 ~ device-110） */
    private final List<String> deviceIds = new ArrayList<>();

    /** 平滑浮动状态 */
    private final Map<String, Double> currentTemperatures = new HashMap<>();
    private final Map<String, Double> currentHumidities = new HashMap<>();
    private final Map<String, Double> currentVoltages = new HashMap<>();

    @PostConstruct
    public void start() {
        if (!enabled) {
            log.info("TCP 二进制上报已禁用（tcp.gateway.enabled=false）");
            return;
        }

        // 初始化设备
        for (int i = 0; i < deviceCount; i++) {
            String deviceId = devicePrefix + String.format("%03d", deviceStartId + i);
            deviceIds.add(deviceId);
            currentTemperatures.put(deviceId, randomInRange(20.0, 35.0));
            currentHumidities.put(deviceId, randomInRange(40.0, 70.0));
            currentVoltages.put(deviceId, randomInRange(210.0, 240.0));
        }

        log.info("TCP 二进制上报启动，目标 {}:{}，共 {} 个设备：{}", host, port, deviceCount, deviceIds);

        // 启动独立的后台线程，与 MQTT 的 @Scheduled 互不干扰
        Thread sender = new Thread(this::runLoop, "tcp-binary-sender");
        sender.setDaemon(true);
        sender.start();
    }

    /** 主循环：每 3 秒上报一轮所有设备 */
    private void runLoop() {
        while (true) {
            long startTime = System.currentTimeMillis();

            for (String deviceId : deviceIds) {
                try {
                    sendOne(deviceId);
                } catch (Exception e) {
                    log.error("TCP 上报失败 [{}]: {}", deviceId, e.getMessage());
                }
            }

            // 精确控制间隔，减去本轮已耗时
            long elapsed = System.currentTimeMillis() - startTime;
            long sleep = Math.max(100, reportIntervalMs - elapsed);
            try {
                Thread.sleep(sleep);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /**
     * 为单个设备生成数据 → 构建二进制帧 → 通过 TCP Socket 发送
     */
    private void sendOne(String deviceId) throws Exception {
        // 1. 生成带平滑浮动的模拟数据
        double temperature = smoothValue(currentTemperatures.get(deviceId), 20.0, 35.0, 1.5);
        double humidity    = smoothValue(currentHumidities.get(deviceId), 40.0, 70.0, 3.0);
        double voltage     = smoothValue(currentVoltages.get(deviceId), 210.0, 240.0, 5.0);

        currentTemperatures.put(deviceId, temperature);
        currentHumidities.put(deviceId, humidity);
        currentVoltages.put(deviceId, voltage);

        // 2. 构建数据 JSON
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("deviceId", deviceId);
        data.put("temperature", Math.round(temperature * 10.0) / 10.0);
        data.put("humidity", Math.round(humidity * 10.0) / 10.0);
        data.put("voltage", Math.round(voltage * 10.0) / 10.0);
        data.put("timestamp", LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));

        String jsonBody = objectMapper.writeValueAsString(data);
        byte[] jsonBytes = jsonBody.getBytes(StandardCharsets.UTF_8);

        // 3. 构建二进制帧
        //    设备 ID 固定 8 字节 ASCII，超长截断，不足右侧补空格
        byte[] deviceIdBytes = new byte[8];
        byte[] rawId = deviceId.getBytes(StandardCharsets.US_ASCII);
        int copyLen = Math.min(rawId.length, 8);
        System.arraycopy(rawId, 0, deviceIdBytes, 0, copyLen);
        if (copyLen < 8) {
            Arrays.fill(deviceIdBytes, copyLen, 8, (byte) 0x20); // 补空格
        }

        int dataLen = jsonBytes.length;
        // 帧结构：起始符(1) + 设备ID(8) + 数据长度(1) + 数据体(N) + 校验和(1)
        byte[] frame = new byte[1 + 8 + 1 + dataLen + 1];
        int idx = 0;
        frame[idx++] = (byte) 0xAA;                         // 起始符
        System.arraycopy(deviceIdBytes, 0, frame, idx, 8);   // 设备 ID
        idx += 8;
        frame[idx++] = (byte) dataLen;                       // 数据长度
        System.arraycopy(jsonBytes, 0, frame, idx, dataLen); // 数据体
        idx += dataLen;

        // 计算校验和：从起始符到数据体所有字节的异或值
        byte checksum = 0;
        for (int i = 0; i < idx; i++) {
            checksum ^= frame[i];
        }
        frame[idx++] = checksum;

        // 4. 短连接发送（try-with-resources 自动关闭）
        try (Socket socket = new Socket(host, port);
             OutputStream out = socket.getOutputStream()) {

            socket.setSoTimeout(3000); // 读超时 3 秒
            out.write(frame);
            out.flush();

            // 尝试读取网关返回的认证响应（非阻塞，有则读，超时忽略）
            try (InputStream in = socket.getInputStream()) {
                // 前 4 字节为响应长度
                byte[] lenBuf = new byte[4];
                int read = in.read(lenBuf);
                if (read == 4) {
                    int respLen = ((lenBuf[0] & 0xFF) << 24) | ((lenBuf[1] & 0xFF) << 16)
                                | ((lenBuf[2] & 0xFF) << 8)  | (lenBuf[3] & 0xFF);
                    if (respLen > 0 && respLen < 4096) {
                        byte[] respBody = new byte[respLen];
                        int respRead = in.read(respBody);
                        if (respRead == respLen) {
                            String resp = new String(respBody, StandardCharsets.UTF_8);
                            log.debug("TCP 响应 [{}]: {}", deviceId, resp);
                        }
                    }
                }
            } catch (SocketTimeoutException e) {
                // 响应超时属正常情况，忽略
            }

            log.debug("TCP 已上报 [{}] -> {}:{} / {}: {}",
                    deviceId, host, port, jsonBody.length(), jsonBody);
        }
    }

    // ========== 平滑浮动算法（与 MQTT 模拟器一致） ==========

    private double smoothValue(double current, double min, double max, double step) {
        double delta = ThreadLocalRandom.current().nextDouble(-step, step);
        return Math.clamp(current + delta, min, max);
    }

    private double randomInRange(double min, double max) {
        return ThreadLocalRandom.current().nextDouble(min, max);
    }
}
