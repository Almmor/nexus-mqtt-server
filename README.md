# Nexus MQTT Server

一个高性能、功能完整的 MQTT 3.1.1 协议 Broker 服务器，使用纯 Node.js 实现。

## 功能特性

- **完整的 MQTT 3.1.1 协议支持**
  - CONNECT / CONNACK - 客户端连接
  - PUBLISH / PUBACK / PUBREC / PUBREL / PUBCOMP - 消息发布（QoS 0, 1, 2）
  - SUBSCRIBE / SUBACK - 主题订阅
  - UNSUBSCRIBE / UNSUBACK - 取消订阅
  - PINGREQ / PINGRESP - 心跳检测
  - DISCONNECT - 断开连接

- **高级功能**
  - 通配符订阅支持 (`+` 单层, `#` 多层)
  - 保留消息 (Retained Messages)
  - 遗嘱消息 (Last Will and Testament)
  - 会话保持 (Clean Session = false)
  - 客户端连接管理

- **性能与可靠性**
  - 支持最多 10,000 并发连接
  - 多级日志记录
  - 优雅的错误处理

## 系统要求

- Node.js >= 18.0.0
- 操作系统: Windows, macOS, Linux

## 安装

```bash
# 进入项目目录
cd nexus-mqtt-server

# 无需额外依赖，项目使用 Node.js 内置模块
```

## 使用方法

### 启动服务器

```bash
# 使用默认配置启动
node src/index.js

# 指定端口和日志级别
node src/index.js -p 1883 -l debug

# 查看帮助
node src/index.js --help
```

### 命令行选项

| 选项 | 说明 | 默认值 |
|------|------|--------|
| `-p, --port <port>` | 服务器端口 | 1883 |
| `-h, --host <host>` | 服务器主机 | 0.0.0.0 |
| `-l, --log-level <level>` | 日志级别 (error, warn, info, debug) | info |
| `--help` | 显示帮助信息 | - |
| `-v, --version` | 显示版本号 | - |

### 配置文件

可以在 `config/config.json` 中配置服务器参数：

```json
{
  "port": 1883,
  "host": "0.0.0.0",
  "maxConnections": 10000,
  "logLevel": "info"
}
```

## 项目结构

```
nexus-mqtt-server/
├── src/
│   ├── core/
│   │   ├── broker.js      # MQTT Broker 核心实现
│   │   ├── client.js      # 客户端连接管理
│   │   └── packet.js      # MQTT 协议数据包解析/构建
│   ├── utils/
│   │   └── logger.js      # 日志工具
│   └── index.js           # 应用程序入口
├── config/
│   └── config.json        # 配置文件
├── tests/
│   └── test.js            # 测试文件
├── package.json           # 项目配置
└── README.md              # 项目说明
```

## 测试

### 使用 MQTT 客户端测试

可以使用任何 MQTT 客户端进行测试，例如 mosquitto-clients：

```bash
# 订阅主题
mosquitto_sub -h localhost -p 1883 -t "test/topic" -v

# 发布消息
mosquitto_pub -h localhost -p 1883 -t "test/topic" -m "Hello Nexus MQTT"

# 带 QoS 的发布
mosquitto_pub -h localhost -p 1883 -t "test/topic" -m "QoS 1 message" -q 1

# 保留消息
mosquitto_pub -h localhost -p 1883 -t "test/topic" -m "Retained message" -r

# 通配符订阅
mosquitto_sub -h localhost -p 1883 -t "test/#" -v
mosquitto_sub -h localhost -p 1883 -t "+/topic" -v
```

### 运行自动化测试

```bash
npm test
```

## API 使用示例

### 作为模块使用

```javascript
const MQTTBroker = require('./src/core/broker');

const broker = new MQTTBroker({
  port: 1883,
  host: '0.0.0.0',
  logLevel: 'info'
});

// 启动服务器
await broker.start();

// 获取统计信息
console.log(broker.getStats());

// 获取客户端列表
console.log(broker.getClients());

// 停止服务器
await broker.stop();
```

## 支持的 MQTT 特性

### QoS 等级

- **QoS 0** - 最多一次 (At most once)
- **QoS 1** - 至少一次 (At least once)
- **QoS 2** - 恰好一次 (Exactly once)

### 主题通配符

- `+` - 匹配单一层级
  - 例如: `home/+/temperature` 匹配 `home/kitchen/temperature`, `home/bedroom/temperature`
  
- `#` - 匹配多层剩余部分
  - 例如: `home/#` 匹配 `home/kitchen/temperature`, `home/bedroom/light/status`

### 保留消息

发布消息时设置 `retain` 标志，新订阅者会立即收到最后一条保留消息。

### 遗嘱消息

客户端连接时可以设置遗嘱消息，当客户端异常断开时，服务器会自动发布该消息。

## 日志级别

- **error** - 仅错误信息
- **warn** - 警告和错误信息
- **info** - 一般信息、警告和错误（默认）
- **debug** - 详细的调试信息

## 许可证

MIT License

## 作者

Nexus Team
