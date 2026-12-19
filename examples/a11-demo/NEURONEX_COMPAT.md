# A11 Demo × taosExplorer（NeuronEX 兼容网关）接入说明

A11 模拟 demo 已内置 `neuroncompat` 兼容网关，可让 taosExplorer 使用“一键接入”按 NeuronEX 形态完成数据流/规则/订阅配置，并经 eKuiper 的 InfluxDB v1 sink 写入 TDengine。

## 1. 前置条件

1. **eKuiper（独立进程或容器）**
   - 管理 API 可从 A11 demo 所在主机访问，例如 `http://127.0.0.1:9081`（本项目 `deploy/neuronex-capture` 的 `ekuiper-capture-proxy`）。
   - eKuiper 的 `neuron` source 地址指向 A11 demo 的 NNG pair0 监听端口，例如：
     - 同机：`NEURON__DEFAULT__URL=tcp://127.0.0.1:7081`
     - 容器内访问宿主机：`NEURON__DEFAULT__URL=tcp://host.docker.internal:7081`（compose 需 `extra_hosts: - "host.docker.internal:host-gateway"`）
   - 需要内置 InfluxDB v1 sink（`lfedge/ekuiper:2.4-full` 已内置）。
2. A11 demo 已能产生实时数据（默认 `-simulate=true` 时通过 `tcp://127.0.0.1:11883` 的 Mosquitto 发布 `v1/+/+/+/data`；或用 `/source` 页面配置真实 MQTT）。

## 2. 启动 A11 Demo

在仓库 `northbound-kit` 目录执行（密码请自行设置，勿使用弱密码）：

```bash
go build -o ./bin/a11-northbound-demo ./examples/a11-demo

A11_COMPAT_PASS='<你的强密码>' ./bin/a11-northbound-demo \
  -addr :7002 \
  -compat-enabled \
  -compat-prefix /neuronex \
  -compat-ekuiper-api http://127.0.0.1:9081 \
  -compat-ekuiper-port 7081 \
  -state ./deploy/a11-compat/a11-northbound-data.json \
  -source-config ./deploy/a11-compat/a11-source-config.json \
  -cache-dir ./deploy/a11-compat/cache
```

启动日志应出现：

```text
[A11 Compat] NeuronEX-compatible API mounted at http://127.0.0.1:7002/neuronex -> eKuiper http://127.0.0.1:9081
[A11Bridge] connected to tcp://127.0.0.1:11883 (user="") subscribed v1/+/+/+/data
```

说明：

- `-compat-pass` 为空（且未设置 `A11_COMPAT_PASS`）时兼容路由不会挂载，以免意外暴露无认证入口。
- `DataProcessing` eKuiper 应用会自动创建并配置为监听 `0.0.0.0:7081`（由 `-compat-ekuiper-port` 控制）；如果同名节点已存在但插件不是 `eKuiper`，启动会报错退出。
- 其他 demo 参数沿用原默认值；插件元数据由 `A11Bridge` 在收到数据帧时自动注册：
  - node plugin：`A11 MQTT`
  - group interval：1000ms
  - tag metadata：按 A11 数值类型推断（float64→DOUBLE(10)、int64→INT64(7)、bool→BOOL(12)、string→STRING(13)）

## 3. taosExplorer 接入配置

在 taosExplorer「数据写入 → 数据采集代理 → Neuron」向导中填写：

| 配置项 | 值 |
| --- | --- |
| Neuron 地址 | `http://<A11 demo 主机局域网IP>:7002/neuronex` |
| 用户名 | `admin` |
| 密码 | 启动时设置的 `A11_COMPAT_PASS` |
| eKuiper 端口 | NeuronEX 形态下不使用（如页面必填可留默认） |
| TDengine 地址 / 目标数据库 | 按你自己的 TDengine / taosAdapter 配置 |

本地实例示例（本机局域网 IP 为 `172.21.4.31`）：

```text
Neuron 地址: http://172.21.4.31:7002/neuronex
用户名: admin
密码: <启动 A11 demo 时传入的 -compat-pass / A11_COMPAT_PASS>
```

可发现的 A11 模拟设备与采集组：

| 设备名（Source） | 采集组 | 说明 |
| --- | --- | --- |
| `siemens_s7_1200_817b8d655368430b` | `running_params` | PLC 遥测（温度/压力/转速/运行标志/序号） |
| `middle_industry_host_security_guard_system_a2fe463065cdb7ab` | `baseline_check` | 主机安全基线 |
| `oil_well_pump_3f9a1c2d4e5f6789` | `realtime_status` | 抽油机实时状态 |

向导确认映射后会生成：

- 共享流 `neuronStream`（`TYPE="neuron", FORMAT="json", SHARED="true"`）
- 每个采集组一条 eKuiper 规则（InfluxDB v1 sink，规则 ID `tdb_<group>_<hash>_rule`）
- 北向应用 `DataProcessing` 的缺失订阅（实际路径为 `<prefix>/api/neuron/subscribes`）

## 4. 验证

1. 在 A11 demo 的兼容 API 查看设备/组/点位（需要先 `POST /neuronex/api/login` 获取 token）：

```bash
curl -sS -X POST http://127.0.0.1:7002/neuronex/api/login \
  -H 'Content-Type: application/json' \
  -d '{"name":"admin","pass":"<密码>"}'
```

2. 用返回的 token 调：

```bash
curl -sS 'http://127.0.0.1:7002/neuronex/api/neuron/node?type=1' -H "Authorization: Bearer <token>"
curl -sS 'http://127.0.0.1:7002/neuronex/api/ekuiper/streams' -H "Authorization: Bearer <token>"
```

3. 在 TDengine 中查询由 eKuiper 规则自动创建的超级表/子表，确认数据持续新增。

## 5. 已知边界

- 兼容路由需要挂载在 Gin RouterGroup 前缀下（`/neuronex` 可替换为任意前缀）；带前缀的 Neuron 地址已验证可用。
- 仅兼容 taosExplorer 一键接入所需管理面：`/api/login`、`/api/neuron/{node,group,tags,node/state,subscribe,subscribes}`、`/api/ekuiper/*`；不含 NeuronEX 的许可证、监控、SSE/WebSocket 等扩展接口。
- eKuiper 侧还需确保 `neuron` source 指向 A11 Demo 的 NNG 监听端口，并使用内置 InfluxDB v1 sink 的版本。
- 本文档不包含任何真实密码或密钥；请用环境变量/参数注入。
