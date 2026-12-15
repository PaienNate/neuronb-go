# Third-Party Software Notices

`northbound-kit` is licensed under the MIT License (see `LICENSE`).
It incorporates and depends on the following open-source components, none of which are GPL/LGPL/AGPL licensed:

## Go Dependencies

| Module | License | Notes |
| --- | --- | --- |
| `github.com/eclipse/paho.mqtt.golang` | **EDL-1.0** (dual-licensed EPL-2.0 OR EDL-1.0) | Used under Eclipse Distribution License v1.0 (BSD-3-Clause equivalent) |
| `github.com/bamchoh/uastack` | MIT | Pure-Go OPC UA stack |
| `github.com/otfabric/go-sparkplugb` | MIT | Pure-Go Sparkplug B 3.0 stack |
| `github.com/segmentio/kafka-go` | MIT | Pure-Go Kafka client |
| `github.com/danielgtaylor/huma/v2` | MIT | OpenAPI 3.1 framework |
| `github.com/gin-gonic/gin` | MIT | HTTP router |
| `github.com/lxzan/gws` | Apache-2.0 | WebSocket engine |
| `github.com/PaienNate/pineutil` | *Pending explicit LICENSE file in upstream repo* | Recommended: add MIT `LICENSE` to `PaienNate/pineutil` |
| `google.golang.org/protobuf` | BSD-3-Clause | Protocol Buffers runtime |
| `golang.org/x/*` | BSD-3-Clause | Go supplementary libraries |
| `github.com/bytedance/sonic`, `github.com/xdg-go/scram` | Apache-2.0 | JSON / SCRAM helpers |

## Frontend Dependencies (Bundled into `webui/dist`)

| Package | License |
| --- | --- |
| `vue`, `vue-router`, `vue-i18n` | MIT |
| `element-plus`, `@element-plus/icons-vue` | MIT |
| `@codemirror/*`, `@lezer/highlight` | MIT |
| `echarts` | Apache-2.0 |
