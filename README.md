# IoT Lab — 工控物联网数据平台

一个完整的工控物联网数据采集与处理平台，基于 Spring Boot 3.2.x + Java 21 构建。

## 架构总览

```
┌─────────────────┐     ┌────────────────┐     ┌──────────────────────────┐
│ device-simulator│────▶│  netty-gateway  │────▶│     data-processor       │
│  10 devices     │     │  TCP:8888       │     │  Kafka → InfluxDB + Redis│
│  MQTT → EMQX    │     │  EMQX → Kafka   │     └──────────────────────────┘
└────────┬────────┘     └────────────────┘              │           │
         │                                               ▼           ▼
         ▼                                          InfluxDB      Redis
       EMQX                                        localhost:8086 远端:6379
    localhost:1883
```

整个平台由三条数据链路组成，数据从设备端产生，经过消息中间件，最终存储到时序数据库和缓存中。

---

## 项目结构

```
iot-lab/
├── device-simulator/     # 设备模拟器（EMQX MQTT）
├── netty-gateway/        # TCP 网关（多协议接入 → Kafka）
├── data-processor/       # 业务处理器（Kafka → InfluxDB + Redis）
├── README.md
└── .gitignore
```

---

## 子项目说明

### [1️⃣ device-simulator](./device-simulator)

**设备模拟器** — 使用 Eclipse Paho MQTT Client 连接本地 EMQX，模拟 10 个设备每 3 秒上报一次数据。

- 连接 EMQX：`tcp://localhost:1883`
- 模拟设备：`device-001` ~ `device-010`
- 上报主题：`device/{deviceId}/data`
- 数据字段：temperature / humidity / voltage / timestamp
- 平滑浮动算法，模拟真实传感器渐变效果

### [2️⃣ netty-gateway](./netty-gateway)

**Netty TCP 网关** — 统一的多协议接入网关，监听 8888 端口，支持协议自动探测。

- **端口**：8888（NIO 模型）
- **协议**：
  - JSON over TCP（首字节 `{`）
  - 自定义二进制协议（首字节 `0xAA`）
- **功能**：
  - 协议自动探测
  - 设备认证（Token 验证）
  - 心跳检测（60 秒读空闲断开）
  - 会话管理（ConcurrentHashMap，支持下发的指令）
  - 数据转发到 Kafka（topic: `iot-device-data`）
- **管道**：IdleStateHandler → ProtocolDetector → [解码器] → AuthHandler → DataForwardHandler

### [3️⃣ data-processor](./data-processor)

**数据业务处理器** — 消费 Kafka 数据，写入 InfluxDB 和 Redis。

- **Kafka 消费者**：监听 `iot-device-data` 主题
- **数据校验**：温度超过 70℃ 或低于 -20℃ 打印告警
- **InfluxDB 存储**：
  - Bucket：`iot_data`
  - Measurement：`device_metrics`
  - Tag：deviceId
  - Fields：temperature, humidity, voltage
- **Redis 缓存**：
  - Key：`device:{deviceId}:latest`
  - TTL：60 秒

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

# 3. 启动设备模拟器（10 个设备上报到 EMQX）
cd device-simulator && mvn spring-boot:run
```

### 验证

```bash
# 查看 Kafka 是否收到数据
kafka-console-consumer --bootstrap-server localhost:9092 --topic iot-device-data

# 查询 InfluxDB 数据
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
