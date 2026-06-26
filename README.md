# IoT Lab — 工控物联网数据平台

一个完整的工控物联网数据采集与处理平台，基于 Spring Boot 3.2.x + Java 21 构建。

## 架构总览

```
┌─────────────────────────────────────────────────────────────────────┐
│                        device-simulator                             │
│  ┌─────────────────────┐     ┌─────────────────────────────┐        │
│  │ MQTT 上报            │     │ TCP 二进制上报               │        │
│  │ device-001 ~ 010     │     │ device-101 ~ 110            │        │
│  │ 每 3 秒 → EMQX       │     │ 每 3 秒短连接 → netty:8888   │        │
│  └────────┬────────────┘     └─────────────┬───────────────┘        │
└───────────┼────────────────────────────────┼────────────────────────┘
            │ MQTT                           │ TCP
            ▼                                ▼
         EMQX                           netty-gateway
     localhost:1883                     TCP:8888 (NIO)
            │                                │
            │ (规则引擎)                       │ (ProtocolDetector)
            │                                ├── JSON over TCP
            │                                └── 二进制协议 (0xAA)
            ▼                                ▼
      ┌──────────────────────────────────────────┐
      │              Kafka Topic                 │
      │          iot-device-data                  │
      └────────────────┬─────────────────────────┘
                       │
                       ▼
                 data-processor
          ┌──────────────────────────┐
          │ 校验温度阈值               │
          │ ↓ InfluxDB (时序存储)      │
          │ ↓ Redis (最新数据缓存)     │
          └──────────────────────────┘
```

数据从设备端产生，经过两条不同路径（MQTT / TCP）最终汇聚到同一个 Kafka Topic，统一落库。

---

## 项目结构

```
iot-lab/
├── device-simulator/     # 设备模拟器（MQTT + TCP 双通道）
├── netty-gateway/        # TCP 网关（多协议自动探测 → Kafka）
├── data-processor/       # 业务处理器（Kafka → InfluxDB + Redis）
├── README.md
└── .gitignore
```

---

## 子项目说明

### [1️⃣ device-simulator](./device-simulator)

**设备模拟器** — 同时运行两条数据链路：

#### MQTT 通道
- 使用 Eclipse Paho MQTT Client 连接 EMQX `tcp://localhost:1883`
- 模拟设备：`device-001` ~ `device-010`
- 上报主题：`device/{deviceId}/data`
- 数据格式 JSON，每 3 秒上报一次

#### TCP 二进制通道
- 使用 Java Socket 直连 Netty 网关 `localhost:8888`
- 模拟设备：`device-101` ~ `device-110`
- 自定义二进制协议，每 3 秒短连接上报一次
- 二进制帧格式：
  ```
  ┌─────────┬──────────────┬──────────┬──────────────┬──────────┐
  │ 起始符  │  设备 ID     │ 数据长度 │   数据体     │  校验和  │
  │  1字节  │   8字节      │  1字节   │   N 字节     │  1字节   │
  │  0xAA   │ ASCII 字符串 │          │  JSON 字符串 │  异或值  │
  │         │ 空格填充至8  │          │              │          │
  └─────────┴──────────────┴──────────┴──────────────┴──────────┘
  ```
- 每次发送后自动关闭连接，模拟短连接设备
- 平滑浮动算法，模拟真实传感器渐变效果

### [2️⃣ netty-gateway](./netty-gateway)

**Netty TCP 网关** — 统一接入网关，监听 8888 端口，协议自动探测。

- **端口**：8888（NIO 模型）
- **协议探测**：`ProtocolDetector` 读取首字节
  - `0xAA` → 自定义二进制协议（`BinaryToDeviceDataDecoder`）
  - 其他 → JSON over TCP（`LengthFieldBasedFrameDecoder` + `JsonToDeviceDataDecoder`）
- **功能**：
  - 协议自动探测，动态装配解码器
  - 设备认证（Token 验证，二进制协议自动认证）
  - 心跳检测（60 秒读空闲断开，仅长连接）
  - 会话管理（ConcurrentHashMap，支持下发的令，仅长连接）
  - 数据转发到 Kafka（topic: `iot-device-data`）
- **Pipeline**：
  ```
  IdleStateHandler → ProtocolDetector → [解码器] → AuthHandler → DataForwardHandler
  ```
- 解码器统一输出 `DeviceData` 对象，下游 AuthHandler / DataForwardHandler 与协议无关

### [3️⃣ data-processor](./data-processor)

**数据业务处理器** — 消费 Kafka 数据，写入 InfluxDB 和 Redis。

- **Kafka 消费者**：监听 `iot-device-data` 主题，3 个并发线程
- **数据校验**：温度超过 70℃ 或低于 -20℃ 打印告警
- **InfluxDB 存储**：
  - Bucket：`iot_data`
  - Measurement：`device_metrics`
  - Tag：deviceId
  - Fields：temperature, humidity, voltage
- **Redis 缓存**：
  - Key：`device:{deviceId}:latest`
  - Value：设备最新 JSON 数据
  - TTL：60 秒

---

## 数据流

| 步骤 | 说明 |
|------|------|
| ① 设备模拟 | `device-simulator` 模拟 20 个设备（10 MQTT + 10 TCP） |
| ② 消息接入 | MQTT 经 EMQX，TCP 经 netty-gateway |
| ③ 数据汇聚 | 两路数据写入同一个 Kafka Topic |
| ④ 业务处理 | `data-processor` 消费 Kafka，校验后写入 InfluxDB + Redis |

---

## 快速开始

### 前提条件

| 中间件 | 地址 | 用途 |
|--------|------|------|
| EMQX | localhost:1883 | MQTT Broker |
| Apache Kafka | localhost:9092 | 消息队列 |
| InfluxDB 2.x | localhost:8086 | 时序数据库 |
| Redis | 111.229.177.132:6379 | 缓存 |

### 启动顺序

```bash
# 1. 启动 Netty 网关（8888 端口）
cd netty-gateway && mvn spring-boot:run

# 2. 启动数据处理器（消费 Kafka，写 InfluxDB + Redis）
cd data-processor && mvn spring-boot:run

# 3. 启动设备模拟器（MQTT + TCP 双通道同时运行）
cd device-simulator && mvn spring-boot:run
```

### 验证

```bash
# 查看 Kafka 数据
kafka-console-consumer --bootstrap-server localhost:9092 --topic iot-device-data

# 查询 InfluxDB
docker exec influxdb influx query \
  'from(bucket:"iot_data") |> range(start:-5m) |> limit(n:5)' \
  --org <your-org>

# 查看 Redis 缓存
redis-cli -h 111.229.177.132 keys 'device:*'
```

---

## 技术栈

- **Java 21** + **Spring Boot 3.2.x**
- **Netty 4.1.x** — NIO TCP 服务器
- **Eclipse Paho MQTT Client** — MQTT 客户端
- **Spring Kafka** — 消息队列生产/消费
- **InfluxDB Client 2.x** — 时序数据库
- **Lettuce** — Redis 客户端（Spring Data Redis）
