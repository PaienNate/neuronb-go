# northbound-kit

**纯 Go、零 CGO（`CGO_ENABLED=0`）** 的 EMQX Neuron 风格北向数据分发库。  
让已有的 Go 业务程序（例如已有自己的 MQTT 解析器、业务总线或内存实时数据）只需几十行代码，就能直接拥有：

- **1:1 复刻的 Neuron 北向管理控制台**（Vue 3 + Element Plus + CodeMirror 6 JSON/模板语法高亮，通过 `go:embed` 直接打包进 Go 二进制，无需单独部署前端）
- **11 款纯 Go 零 CGO 北向分发插件**：`MQTT`、`MQTT v2`、`AWS IoT`、`Azure IoT`、`Sparkplug B`、`OPC UA Server`、`WebSocket`、`Kafka`、`eKuiper`、`Webhook`、`Monitor`
- **非阻塞多路扇出引擎**：每个北向应用独立有界队列与背压策略、原子统计指标、JSON 持久化、双向反控路由
- **Huma v2 + Gin REST API**：自动生成 OpenAPI 3.1（`/openapi.json` & `/docs`）

---

## 1. 先花 1 分钟理解 Neuron 的设计理念

如果你之前没用过 EMQX Neuron，先看懂下面这张图，整个库就全通了：

```text
  你的宿主 Go 程序（南向：数据从哪来）                    northbound-kit（北向：数据往哪去）
┌─────────────────────────────────────┐         ┌────────────────────────────────────────────┐
│                                     │         │  Engine（路由总线 + 持久化 + 状态/指标）    │
│  你的 MQTT 解析 / 内存流 / 设备采集   │         │                                            │
│                                     │         │     ┌─▶ MQTT / MQTT v2 / AWS / Azure（上云）│
│  Source: "MQTT-Parser"              │  Publish│     ├─▶ Sparkplug B（工业 UNS 统一命名空间） │
│    ├── Group: "telemetry"           │────────▶│ ───▶├─▶ OPC UA Server（SCADA/HMI 主动来读） │
│    │     ├── temperature = 26.5     │         │     ├─▶ WebSocket（大屏/Web 实时推送）       │
│    │     └── pressure    = 101.3    │  OnWrite│     ├─▶ Kafka / eKuiper（大数据/边缘计算）   │
│    └── Group: "alarm"               │◀────────│ ◀───└─▶ Webhook（HTTP JSON 回调）           │
│                                     │         │                                            │
└─────────────────────────────────────┘         └────────────────────────────────────────────┘
```

### 为什么分成「南向」和「北向」？
在工业物联网网关（EMQX Neuron）的架构里，数据流被严格解耦为两半：
1. **南向（Southbound / 数据源）**：负责**产生数据**，以及执行下发的**控制写入**。它不需要关心数据将来要发给 MQTT、Kafka 还是 OPC UA。
2. **北向（Northbound / 数据去向）**：负责**分发数据**。运维或客户在 Web 页面上创建各种北向应用（如云端 MQTT、厂内 OPC UA Server），再通过 **「添加订阅」** 把关心的南向数据组勾进去，数据就会按对应协议格式实时发出去。

### 为什么 `northbound-kit` 不做南向采集页面？
因为你的 Go 程序**本身就已经有数据源了**（比如已经写好的 MQTT 解析、业务内存数据或自有采集逻辑），不需要再在页面里重复配置串口/PLC 地址表。  
`northbound-kit` 把南向抽象成了一套极轻的 Go 接口——**你只负责“告诉引擎我有哪些源和组 + 源源不断往里推数据”，页面上看到的「南向设备 / 组」就自动由你的 Go 程序驱动**。

### 界面术语 ↔ Go 代码概念对照表

| Web 控制台页面术语 | 对应的 Go 代码概念 | 举例 |
| --- | --- | --- |
| **南向设备** | `Source`（数据源名称） | `"MQTT-Parser"`、`"PLC-01"` |
| **采集组 / 组** | `Group`（该源下的业务分组） | `"telemetry"`、`"alarm"` |
| **点位（Tag）** | `DataFrame.Values` 中的每个 key | `"temperature": 26.5` |
| **点位错误码** | `DataFrame.Errors` 中的错误码 | `"bad_sensor": 2014` |
| **静态点位** | 运维在前端组列表填的固定 JSON 属性 | `{"location": "sh", "line": 3}` |
| **北向应用** | 前端创建的一个分发目标实例 | `mqtt-cloud`、`opcua-scada` |
| **反向控制（写 Tag）** | 上游协议发来的写指令，路由到 `OnWrite` | `WriteRequest{Source, Group, Tag, Value}` |

---

## 2. 核心指南：如何注册并接入自己的数据源（南向）

### 2.1 选择合适的数据源注册方式

前端「添加订阅」弹窗里的「南向设备 → 组」列表，由以下 4 种方式共同提供（可任意组合）：

#### 方式 A：`engine.EmbedSource(...)` —— 进程内数据源（**最推荐，90% 场景首选**）
适合你的数据来自本进程内的解析器/内存总线（没有独立外接设备掉线概念）。  
调用 `EmbedSource` 会一次性完成源与组的注册，并**默认该数据源永远处于在线且运行中（`LinkStateConnected`, `RunningStateRunning`）**：

```go
// 注册一个进程内数据源，默认永远在线，可直接链式挂载反控与推数
parserSrc := engine.EmbedSource("MQTT-Parser", "telemetry", "alarm").
    OnWrite(func(req nb.WriteRequest) error {
        // 处理来自 MQTT / OPC UA / Sparkplug B / WebSocket 的写回指令
        return sendDownlinkControl(req.Group, req.Tag, req.Value)
    })

// 在你的解析回调里随时推送实时数据
parserSrc.Publish("telemetry", map[string]any{
    "temperature": 26.5,
    "pressure":    101.3,
})
```

#### 方式 B：`engine.Source(...)` —— 带真实通断状态的外部设备源
如果你的每个 `Source` 对应一台真实的外部设备或子采集连接，且希望 **MQTT 驱动状态上报（`state/update`）** 和 **MQTT V2 设备 retain 状态（`{prefix}/{device}/state`）** 如实反映设备上线/掉线，使用 `engine.Source(name)`：

```go
// 新建时初始状态为 (LinkStateDisconnected, RunningStateReady)
meter := engine.Source("PowerMeter-01").
    RegisterGroups("realtime", "energy").
    OnWrite(handleMeterWrite)

// 外部设备连上时上报在线（会立刻触发 MQTT V2 更新设备 retain 状态）
meter.SetState(nb.LinkStateConnected, nb.RunningStateRunning)
meter.Publish("realtime", map[string]any{"voltage": 220.5, "current": 12.3})

// 外部设备断线时上报离线
meter.SetState(nb.LinkStateDisconnected, nb.RunningStateStopped)
```

#### 方式 C：`nb.WithCatalog(...)` —— 对接你现有的动态设备台账
如果设备列表保存在数据库、Redis 或设备管理中心里会动态增删，可在初始化引擎时注入目录回调函数；前端每次打开「添加订阅」弹窗都会实时拉取最新列表：

```go
engine, err := nb.New(
    nb.WithCatalog(func() []nb.SourceMeta {
        return myDeviceRepo.ListSourcesWithGroups()
    }),
    // ...
)
```

#### 方式 D：`nb.WithAutoDiscover(true)` —— 自动发现（零预先注册）
默认已开启。即使你从未调用过 `EmbedSource` 或 `RegisterSource`，只要调用过一次 `engine.Publish(...)`，对应的 `(Source, Group)` 就会自动注册进目录并出现在前端下拉框中。

> 兼容旧方法：`engine.RegisterSource("name", "g1", "g2")` 同样保留，默认在线，适合仅做纯注册的场景。

---

### 2.2 构造并推送实时数据（`DataFrame` 规范）

引擎提供三种等价的推送入口，**全部并发安全且严格非阻塞**（每个北向应用有独立有界通道，下游 Broker 断网或卡顿只会触发该应用的背压丢弃或离线缓存，**绝不会阻塞你的宿主业务协程**）：

```go
// 1. 快捷方式：只推点位键值（最常用，时间戳自动补 time.Now()）
parserSrc.Publish("telemetry", map[string]any{
    "temperature": 26.5,
    "running":     true,
    "seq":         1001,
})

// 2. 预绑定通道：高频循环里免重复传 source/group
w := parserSrc.Writer("telemetry")
w.Push(map[string]any{"temperature": 26.8})

// 3. 完整 DataFrame：需要自定义采集时间戳、上报点位错误码或元数据（单位/质量）时使用
parserSrc.PublishFrame(nb.DataFrame{
    Group:     "telemetry",
    Timestamp: sampleTime, // 留零值则引擎自动补 time.Now()
    Values: map[string]any{
        "temperature": 26.5,
        "pressure":    101.3,
    },
    Errors: map[string]int{
        "humidity_sensor": 2014, // 采集失败的点位放这里，不要塞进 Values！
    },
    Metas: map[string]map[string]any{
        "temperature": {"unit": "C", "quality": 0},
    },
})
```

### 2.3 跨全协议兼容的 4 条关键规范（强烈建议遵守）

因为前端运维随时可能把你的同一个数据源同时订阅给 **MQTT、MQTT V2、Sparkplug B、OPC UA Server、WebSocket、Kafka** 等不同协议，喂数据时遵守以下 4 条约束可以避免所有隐性踩坑：

1. **命名规范（`Source` / `Group` / `Tag`）**
   - 建议使用 **字母、数字、`-`、`_`**（如 `PLC-01`、`telemetry`、`temp_1`），不能为空。
   - **不要包含 `/`, `+`, `#`**：MQTT V2 和 Sparkplug B 会将其拼入 MQTT Topic（虽然内部做了 `_` 转义兜底，但合法命名最干净，便于反控精确匹配）。
   - **尽量不要包含 `.`**：OPC UA Server 的节点 ID 遵循 EMQX Neuron 规范 `ns=1;s={Source}.{Group}.{Tag}`，名称里带 `.` 会影响浏览可读性。
2. **点位值类型保持基础标量且类型稳定**
   - 推荐使用 4 种标准标量：**`bool`**、**整型**（`int`/`int32`/`int64`/`uint64`）、**浮点**（`float32`/`float64`）、**`string`**。
   - **同一 `Tag` 不要在运行中随意变换类型**（例如上一帧 `26.5` 浮点，下一帧 `"offline"` 字符串）：JSON 类协议虽然能发，但 **OPC UA Server** 和 **Sparkplug B** 是强类型协议，类型突变会触发 OPC UA 强转或 Sparkplug B 重发 `DBIRTH`。
   - 数组/嵌套对象在 JSON 协议中正常输出；在 ECP-format、静态点位、OPC UA、Sparkplug B 中会自动退化为 JSON 字符串。
3. **采集失败的点位走 `Errors`，不要塞进 `Values`**
   - 某点位异常时，从 `Values` 中移除并放入 `Errors[tag] = 非零错误码`。
   - 各北向插件会自动按各自规范处理：MQTT `Values-format` 进 `errors` 对象、ECP-format 自动过滤、Sparkplug B 标为 `QualityBad(0)`、OPC UA Server 标为 `StatusBad`。
4. **避免与前端配置的「静态点位」重名**
   - 运维可在前端「组列表」为每个订阅组配置静态点位（如 `{"factory": "SZ-01"}`）。若重名，`Values-format` 下静态点位会覆盖实时值，`Tags/ECP` 下会重复上报。

---

### 2.4 反向控制（下行写回）与点位级读写权限

对照 EMQX Neuron 原版 C 的设计（`北向协议 → 点位读写属性校验 → Manager 按南向节点名路由 → 目标南向驱动 write_tag → 回执`），`northbound-kit` 提供**数据源级 + 点位级**两层权限把关：

1. **数据源级总开关（默认全局只读）**
   - 优先匹配按 Source 绑定的处理器：`src.OnWrite(fn)` 或 `engine.OnSourceWrite("MQTT-Parser", fn)`；
   - 未单独绑定时，回退到全局处理器：`engine.OnWrite(fn)`；
   - **两者均未注册**：视作只读源——**OPC UA Server 会直接将该源下所有节点标记为 `CurrentRead`（只读）**，且所有写入请求统一返回 `nb.ErrWriteNotSupported`（MQTT / HTTP 错误码 `2012`，OPC UA `StatusBadNotWritable`）。
2. **点位级读写权限（可选精细控制）**
   注册了 `OnWrite` 后，可按需进一步限定哪些点位允许写（静态点位始终只读）：
   - **白名单模式（推荐，适合点位多但只有少数设定值可写）**：
     ```go
     src.SetWritableTags("ctrl", "setpoint", "valve_cmd") // 仅这 2 个点位可写，其余自动只读
     ```
   - **单点显式覆盖**：
     ```go
     src.SetTagWritable("ctrl", "temperature", false)
     ```
   - **随帧元数据声明**（对齐 Neuron `neu_attribute_e` 位掩码）：
     ```go
     frame.Metas = map[string]map[string]any{
         "temperature": {"writable": false},                 // 或 {"attribute": nb.TagAttrRead}
         "setpoint":    {"attribute": nb.TagAttrReadWrite},  // 1|2 = 3
     }
     ```
   - 以上规则修改后会**实时同步到运行中的 OPC UA Server 地址空间**（自动切换节点的 `AccessLevel`），并对 MQTT / MQTT V2 / Sparkplug B / WebSocket / HTTP `/api/v2/write*` 统一生效，非法写入返回 `nb.ErrTagNotWritable`（错误码 `2012` / `StatusBadNotWritable`）。

> **全协议统一入口**：无论是 MQTT `write/req`、MQTT V2 `{prefix}/{device}/write/request`、Sparkplug B `DCMD`（含别名自动反解）、OPC UA Server `Write`、WebSocket 下行控制 JSON，还是 HTTP `/api/v2/write*`，都会经由同一套权限校验后翻译成 `nb.WriteRequest{App, Source, Group, Tag, Value}` 送入你的回调函数。

---

## 3. 内置北向插件一览（共 11 款，全部纯 Go 零 CGO）

所有插件通过 `nb.WithPlugins(...)` 按需注册；**前端页面完全由插件 Schema 动态驱动，注册哪些页面就自动显示哪些**。

| 分类 | 插件名 | 底层纯 Go 依赖 | 核心能力 |
| --- | --- | --- | --- |
| **数据上云** | `MQTT` | `paho.mqtt.golang` | 5 种格式（`values`/`tags`/`ECP`/`Custom`/`protobuf`）、静态点位、离线缓存、驱动状态上报、TLS/mTLS、读写反控 |
| | `MQTT v2` | `paho.mqtt.golang` | 按设备自动生成 Topic、网关/设备 retain 在线状态、`data-template`/`tag-template` 模板、离线缓存、反控 |
| | `AWS IoT` | `paho.mqtt.golang` | 8883 mTLS、离线缓存、写请求/响应反控 |
| | `Azure IoT` | `paho.mqtt.golang` | SAS / X.509 认证、固定 `devices/{device-id}/messages/events/` 与 C2D 反控 |
| **工业 UNS** | `Sparkplug B` | `otfabric/go-sparkplugb` | Sparkplug B 3.0.0 Edge Node：`NBIRTH`/`DBIRTH`/`DDATA`/`DDEATH`/`NDEATH`、Alias 压缩、`DCMD` 反控、历史补传 |
| **上位系统** | `OPC UA Server` | `bamchoh/uastack`（零依赖） | 标准地址空间 `ns=1;s={Source}.{Group}.{Tag}`、订阅即暴露、账密认证、Basic256Sha256/ECC、自动自签 PKI、`Write` 反控 |
| | `WebSocket` | `pineutil/evsocket/v2` | 支持 Client 主动推送（指数退避重连 + wss/mTLS）与 Server 本地监听双模式、下行 JSON 反控 |
| **大数据/边缘** | `Kafka` | `segmentio/kafka-go` | 压缩、批处理、ACKs、PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 + TLS |
| | `eKuiper` | `mangos/v3` (NNG pair0) | NNG pair0 JSON 流输出（`node_name`/`group_name`/`values`/`errors`/`metas`），对齐官方 Neuron 插件，支持 eKuiper Neuron sink 反向控制 |
| **通用/内置** | `Webhook` | Go `net/http` | HTTP POST JSON 推送，支持 Custom Schema 与 Bearer Token |
| | `Monitor` | `paho.mqtt.golang` | 单例系统监控节点（不可删除/重命名，1:1 对齐 Neuron） |

### 可选 NeuronEX 兼容网关（taosExplorer 一键接入）

`neuroncompat` 包可选注册 NeuronEX 网关风格路由（测试过任意前缀，如 `/neuronex`）：

- `POST /api/login`（`{"name","pass"}` → `{"token","role"}`；鉴权由 `AuthProvider` 接口提供，内置 `StaticAuth`、`CredentialAuth`、`AuthFuncs`）
- `/api/neuron/*`（node/group/tags/subscribe/subscribes 适配到 `Engine`）
- `/api/ekuiper/*`（ReverseProxy 到由用户配置的 eKuiper REST 地址，保留原始路径与状态码）

```go
auth, _ := neuroncompat.NewStaticAuth(neuroncompat.StaticAuthConfig{
    Username: "admin", Password: os.Getenv("NB_COMPAT_PASS"),
})
_, err := neuroncompat.MountGin(r, "/neuronex", engine, neuroncompat.Options{
    Auth:                     auth,
    EKuiperAPI:               "http://127.0.0.1:9081",
    AutoProvisionDefaultApp:  true, // 自动创建并启动名为 DataProcessing 的 eKuiper 应用
    DefaultAppName:           "DataProcessing",
    DefaultEKuiperListenHost: "0.0.0.0",
    DefaultEKuiperListenPort: 7081,
})
```

可选地在数据源注册时补充 NeuronEX 元数据：

```go
src := engine.EmbedSource("dev-1", "g1").
    SetPlugin("Modbus TCP").
    SetGroupInterval("g1", 1000).
    SetTagMeta("g1", nb.TagMeta{Name: "temperature", Type: nb.TagTypeDouble, Attribute: int(nb.TagAttrRead|nb.TagAttrSubscribe)})
```

A11 demo 已集成该网关，配置说明见 `examples/a11-demo/NEURONEX_COMPAT.md`。

---

## 4. 完整快速集成示例

```go
package main

import (
	"log"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/plugins/ekuiper"
	"github.com/PaienNate/neuronb-go/plugins/kafka"
	"github.com/PaienNate/neuronb-go/plugins/monitor"
	"github.com/PaienNate/neuronb-go/plugins/mqtt"
	"github.com/PaienNate/neuronb-go/plugins/mqttv2"
	"github.com/PaienNate/neuronb-go/plugins/opcuaserver"
	"github.com/PaienNate/neuronb-go/plugins/sparkplugb"
	"github.com/PaienNate/neuronb-go/plugins/webhook"
	wsplugin "github.com/PaienNate/neuronb-go/plugins/websocket"
	"github.com/PaienNate/neuronb-go/webui"
)

func main() {
	// 1. 初始化引擎，按需装配北向插件
	engine, err := nb.New(
		nb.WithStore(nb.NewJSONFileStore("./northbound-data.json")),
		nb.WithPlugins(
			monitor.New(),
			mqtt.New(),
			mqttv2.New(),
			mqtt.NewAWSIoT(),
			mqtt.NewAzureIoT(),
			sparkplugb.New(),
			opcuaserver.New(),
			wsplugin.New(),
			kafka.New(),
			ekuiper.New(),
			webhook.New(),
		),
		nb.WithAutoDiscover(true),
		nb.WithQueueSize(1024),
		nb.WithBackpressurePolicy(nb.BackpressureDropOldest),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()

	// 2. 注册你的上游数据源（EmbedSource 默认永远在线）
	mqttSrc := engine.EmbedSource("MQTT-Parser", "telemetry", "alarm").
		OnWrite(func(req nb.WriteRequest) error {
			log.Printf("收到反控: group=%s tag=%s value=%v", req.Group, req.Tag, req.Value)
			return nil
		})

	// 3. 挂载到现有 Gin（支持根路径 "" 或任意子路径如 "/northbound"）
	r := gin.Default()
	webui.MountGin(r, "", engine)

	// 4. 在你的采集/解析协程里直接推送实时数据（并发安全、非阻塞）
	mqttSrc.Publish("telemetry", map[string]any{
		"temperature": 26.5,
		"rpm":         1450,
	})

	_ = r.Run(":7000")
}
```

---

## 5. 运行 Demo、静态构建与端到端冒烟测试

### 运行演示程序
```bash
# 零 CGO 静态编译（单文件包含全部嵌入式前端产物）
CGO_ENABLED=0 go build -o ./bin/northbound-demo ./examples/demo
./bin/northbound-demo -addr :7000
```
访问地址：
- 1:1 北向控制台：`http://127.0.0.1:7000/`
- Huma API 文档：`http://127.0.0.1:7000/docs`
- OpenAPI 3.1 Spec：`http://127.0.0.1:7000/openapi.json`

### 运行单元测试（含竞态检查）
```bash
go test -v -race -timeout 60s ./...
```

### 部署冒烟环境并跑全协议端到端冒烟测试（25 项检查）
```bash
# 1. 启动隔离的 Mosquitto 测试 Broker（端口 11883）
docker compose -f deploy/smoke/docker-compose.yml up -d

# 2. 执行全协议端到端冒烟（覆盖 REST/UI、MQTT V1/V2、Sparkplug B、WebSocket、OPC UA、eKuiper、Webhook）
go run ./cmd/smoke-test -bin ./bin/northbound-demo -mqtt-host 127.0.0.1 -mqtt-port 11883
```

---

## 6. 二次开发与扩展

### 扩展自定义北向插件
实现 [plugin.go](plugin.go) 中的 `nb.Plugin` 与 `nb.PluginInstance` 接口（可选实现 `nb.SubscriptionObserver` 感知订阅增删、`nb.SourceStateObserver` 感知上游源通断），在 `nb.WithPlugins(...)` 中注册后，前端插件页、创建弹窗、表单配置与组订阅均自动生效，**前端无需改动**。

### 重新生成 OpenAPI & Hey API 前端构建产物
```bash
# 1. 从 Huma 导出最新 openapi.json
go run ./cmd/openapi-gen -out openapi.json

# 2. 生成 TypeScript SDK 并构建静态资源到 webui/dist（供 go:embed 打包）
cd web && pnpm gen:api && pnpm build
```

---

## 离线缓存（可插拔 Store-and-Forward）与脏数据防护

### 1. 内置零 CGO 分段 WAL 落盘队列（开箱即用）

默认通过 `nb.WithOfflineQueueFactory` 注入离线队列工厂，所有支持离线缓存的插件（`MQTT` / `MQTT v2` / `AWS IoT` / `Azure IoT` / `Sparkplug B` / `Kafka` / `WebSocket` / `Webhook`）统一复用同一套保序补传引擎：

```go
engine, err := nb.New(
    nb.WithStore(nb.NewJSONFileStore("./northbound-data.json")),
    // 内置纯 Go 零 CGO 分段 WAL 落盘队列（CRC32 校验防断电半写、满盘自动按段淘汰）
    nb.WithOfflineQueueFactory(nb.NewDiskOfflineQueueFactory("./cache")),
    // 可选：自定义数据清洗/过滤钩子（NaN/Inf 隔离和非法时间戳修正已默认内置）
    nb.WithFrameSanitizer(func(f nb.DataFrame) (nb.DataFrame, bool) {
        return f, true
    }),
)
```

保序与可靠性机制：
- **严格 FIFO（防乱序）**：断线期间、发送超时失败、或重连后积压尚未追平时，新到的实时帧全部先入队尾（禁止实时插队）；
- **`Peek -> Send -> Ack`**：补传协程只读队头不提前出队，收到下游确认（MQTT `PUBACK` / Kafka ACK / HTTP 2xx）才推进游标；失败按指数退避原地重试队头，绝不回插队尾；
- **Sparkplug B 历史补传**：断线积压自动序列化为 Protobuf 持久化并标记 `is_historical=true`，重连完成 `NBIRTH`/`DBIRTH` 后顺序补传；
- **脏数值隔离**：`Engine.Publish` 默认将 `float32/float64` 的 `NaN`/`±Inf` 自动摘除并转入 `DataFrame.Errors[tag] = nb.ErrCodeInvalidTagValue (2014)`，防止单个坏点炸毁整帧 JSON 序列化。

### 2. 插拔自定义存储（Redis / PostgreSQL 示例）

核心库不强依赖 `go-redis` 或 `gorm`，宿主程序只需实现 `nb.OfflineQueue` 的 6 个方法（`Enqueue` / `Peek` / `Ack` / `Len` / `Bytes` / `Close`）并通过 `nb.WithOfflineQueueFactory` 传入即可：

- **Redis（推荐用于平台侧高吞吐）**：每个 `appName` 对应一个 Key（如 `nb:cache:<app>`），使用 Redis List（`RPUSH` + `LTRIM` 控上限、`LINDEX 0` 做 `Peek`、`LPOP` 做 `Ack`）或 Redis Stream（`XADD MAXLEN ~`、`XRANGE COUNT 1`、`XDEL`）。
- **PostgreSQL（适合低频强审计 / 复用业务库）**：单表 `nb_offline_cache(id BIGSERIAL PRIMARY KEY, app TEXT, target TEXT, qos SMALLINT, payload BYTEA, meta JSONB, created_at BIGINT)`，`Enqueue` 执行 `INSERT`，`Peek` 执行 `SELECT ... WHERE app=$1 ORDER BY id ASC LIMIT 1`，`Ack` 执行 `DELETE FROM nb_offline_cache WHERE id=$1`。

---

## 鉴权集成（宿主中间件挂载）与 HTTP 读写点位接口

### 1. 为什么不内置第二套用户/JWT 登录系统？

EMQX Neuron 独立部署时自带一套 RSA-256 JWT 登录与用户管理（`/api/v2/login`）。而 `northbound-kit` 定位为**嵌入宿主 Go/Gin 平台的组件库**，为了避免在宿主系统里出现「两套登录页、两套 Token、两套用户权限表」，本库默认不接管身份认证，而是通过 `MountOption` **直接挂载宿主平台的鉴权、RBAC 与审计中间件**：

```go
webui.MountGin(r, "/northbound", engine,
    // 1. 保护全部北向管理接口 (/api/v1/*) 与读写接口 (/api/v2/*)；
    //    静态前端页面 (/, /assets/*) 不受拦截，便于 SPA 加载后透传宿主 Token（如 Authorization / x-token）
    webui.WithAuthMiddleware(hostMiddleware.JWTAuth()),

    // 2. 单独为设备写点接口 (/api/v2/write*) 追加更严格的权限校验或操作审计（支持标准 Gin around 中间件）
    webui.WithWriteMiddleware(hostMiddleware.RequireDeviceWriteRole(), hostMiddleware.AuditLog()),

    // 3. 如不需要通过 HTTP 暴露设备写点能力，可直接彻底关闭 /api/v2/write* 路由（只读模式）
    // webui.WithDisableWriteAPI(true),
)
```

> **安全提示**：`/api/v2/write`、`/api/v2/write/tags`、`/api/v2/write/gtags` 会直接触发已注册的 `OnSourceWrite` / `OnWrite` 设备反向控制回调。生产环境暴露给非回环网络时，**务必配置 `WithAuthMiddleware` + `WithWriteMiddleware`（或在反向代理层强制鉴权），或通过 `WithDisableWriteAPI(true)` 显式关闭写接口**。

### 2. 兼容 EMQX Neuron 的 5 个 HTTP 点位读写接口

均自动纳入 `/openapi.json` 与 `/docs`（Huma OpenAPI 3.1）：

| 方法与路径 | 说明 | 请求体样例 |
|---|---|---|
| `POST /api/v2/read` | 读取指定源/组的最新点位快照（支持 `name` / `desc` 过滤与 `tags` 白名单） | `{"node":"MQTT-Parser","group":"telemetry","tags":["temperature","pressure"]}` |
| `POST /api/v2/read/paginate` | 分页查询最新点位（支持 `is_error: true` 仅看异常点位） | `{"node":"MQTT-Parser","group":"telemetry","current_page":1,"page_size":20,"is_error":false}` |
| `POST /api/v2/write` | 单点反向写入 | `{"node":"MQTT-Parser","group":"telemetry","tag":"setpoint","value":42}` |
| `POST /api/v2/write/tags` | 同组多点批量写入 | `{"node":"MQTT-Parser","group":"telemetry","tags":[{"tag":"sp1","value":10},{"tag":"sp2","value":20}]}` |
| `POST /api/v2/write/gtags` | 跨组多点批量写入 | `{"node":"MQTT-Parser","groups":[{"group":"telemetry","tags":[{"tag":"sp1","value":10}]}]}` |
