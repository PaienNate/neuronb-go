package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os/signal"
	"syscall"
	"time"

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
	addr := flag.String("addr", ":7000", "HTTP listen address")
	stateFile := flag.String("state", "./northbound-data.json", "JSON persistence file path")
	cacheDir := flag.String("cache-dir", "./cache", "Disk WAL offline cache directory")
	seedAll := flag.Bool("seed-all", true, "Pre-configure live demo apps (MQTT v1/v2, Sparkplug B, OPC UA, WebSocket, Monitor)")
	mqttHost := flag.String("mqtt-host", "127.0.0.1", "Demo MQTT broker host")
	mqttPort := flag.Int("mqtt-port", 11883, "Demo MQTT broker port")
	opcuaPort := flag.Int("opcua-port", 4840, "Demo OPC UA server listen port")
	wsPort := flag.Int("ws-port", 18090, "Demo WebSocket server listen port")
	flag.Parse()

	// 1. Create the Northbound Engine with all 1:1 Neuron northbound plugins + Webhook.
	engine, err := nb.New(
		nb.WithStore(nb.NewJSONFileStore(*stateFile)),
		nb.WithOfflineQueueFactory(nb.NewDiskOfflineQueueFactory(*cacheDir)),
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
	)
	if err != nil {
		log.Fatalf("init northbound engine: %v", err)
	}
	defer engine.Close()

	// Optional fallback global write-back handler for sources without a dedicated per-source handler.
	engine.OnWrite(func(req nb.WriteRequest) error {
		log.Printf("[Reverse Write (Global)] app=%s source=%s group=%s tag=%s value=%v",
			req.App, req.Source, req.Group, req.Tag, req.Value)
		return nil
	})

	// 2. Register upstream real-time sources:
	// - EmbedSource: in-process sources (always online & running by default), with optional per-source OnWrite.
	// - Source: external sources whose live link/running state can be updated dynamically via SetState.
	mqttParserSrc := engine.EmbedSource("MQTT-Parser", "telemetry", "alarm").
		SetProperties(map[string]any{"gateway_id": "gw-demo-01", "line": "Line-A"}).
		OnWrite(func(req nb.WriteRequest) error {
			log.Printf("[Reverse Write (MQTT-Parser)] app=%s group=%s tag=%s value=%v",
				req.App, req.Group, req.Tag, req.Value)
			return nil
		})
	workshopSrc := engine.EmbedSource("Workshop-A", "metrics", "status")
	powerMeterSrc := engine.Source("PowerMeter-01").
		RegisterGroups("realtime", "energy").
		SetState(nb.LinkStateConnected, nb.RunningStateRunning)
	_, _, _ = mqttParserSrc, workshopSrc, powerMeterSrc

	// Seed demo apps on first run (note: singleton "monitor" is created automatically, so len == 1 on clean start).
	if len(engine.ListNodes()) <= 1 {
		_, _ = engine.CreateNode("demo-webhook", "Webhook")
		_ = engine.SetNodeSetting("demo-webhook", map[string]any{
			"url":        "http://127.0.0.1:7000/webhook/receive",
			"format":     nb.UploadFormatCustom,
			"schema":     "{\n  \"device\": \"${node}\",\n  \"group\": \"${group}\",\n  \"ts\": \"${timestamp}\",\n  \"metrics\": \"${tag_values}\",\n  \"static\": \"${static_tag_values}\",\n  \"gateway\": \"go-northbound-kit\"\n}",
			"timeout-ms": 3000,
		})
		_ = engine.AddSubscription(nb.Subscription{
			App:    "demo-webhook",
			Source: "MQTT-Parser",
			Group:  "telemetry",
			Params: &nb.SubscriptionParams{
				StaticTags: map[string]any{"factory": "SZ-01", "line": 3},
			},
		})

		if *seedAll {
			// Singleton Monitor
			_ = engine.SetNodeSetting("monitor", map[string]any{
				"client-id":          "demo-monitor",
				"event-topic-prefix": "/neuron/demo/event",
				"heartbeat-interval": 15,
				"heartbeat-topic":    "/neuron/demo/heartbeat",
				"host":               *mqttHost,
				"port":               *mqttPort,
			})

			// MQTT V1
			_, _ = engine.CreateNode("mqtt-cloud", "MQTT")
			_ = engine.SetNodeSetting("mqtt-cloud", map[string]any{
				"client-id":                 "demo-mqtt-v1",
				"host":                      *mqttHost,
				"port":                      *mqttPort,
				"qos":                       1,
				"format":                    nb.UploadFormatValues,
				"upload-err":                true,
				"offline-cache":             true,
				"cache-mem-size":            4,
				"cache-disk-size":           32,
				"cache-sync-interval":       100,
				"upload-drv-state":          true,
				"upload-drv-state-topic":    "/neuron/mqtt-cloud/state",
				"upload-drv-state-interval": 10,
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "mqtt-cloud",
				Source: "MQTT-Parser",
				Group:  "telemetry",
				Params: &nb.SubscriptionParams{
					Topic:      "/neuron/mqtt-cloud/telemetry",
					StaticTags: map[string]any{"location": "sh", "sn_number": "123456"},
				},
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "mqtt-cloud",
				Source: "Workshop-A",
				Group:  "metrics",
				Params: &nb.SubscriptionParams{Topic: "/neuron/mqtt-cloud/metrics"},
			})

			// MQTT V2 (showcasing 1:1 Neuron template engine: ${properties}, ${TIME:...}, ${tags[name].unit}, meta aliases & ${tag.error})
			_, _ = engine.CreateNode("mqtt-v2-edge", "MQTT v2")
			_ = engine.SetNodeSetting("mqtt-v2-edge", map[string]any{
				"client-id":           "demo-mqtt-v2",
				"host":                *mqttHost,
				"port":                *mqttPort,
				"qos":                 1,
				"offline-cache":       true,
				"cache-mem-size":      4,
				"cache-disk-size":     32,
				"cache-sync-interval": 100,
				"topic-prefix":        "neuron/${app}",
				"data-template": "{\n  \"timestamp\": \"${timestamp}\",\n  \"time_utc\": \"${TIME_UTC}\",\n  \"time_fmt\": \"${TIME:%Y-%m-%d %H:%M:%S}\",\n  \"device\": \"${device}\",\n  \"group\": \"${group}\",\n  \"gateway_id\": \"${properties[gateway_id]}\",\n  \"properties\": \"${properties}\",\n  \"temp_unit\": \"${tags[temperature].unit}\",\n  \"tags\": \"${tags}\"\n}",
				"tag-template":  "{\n  \"name\": \"${tag.name}\",\n  \"value\": \"${tag.value}\",\n  \"timestamp\": \"${tag.timestamp}\",\n  \"sourceTimestamp\": \"${tag.sourceTimestamp}\",\n  \"quality\": \"${tag.quality}\",\n  \"description\": \"${tag.description}\",\n  \"unit\": \"${tag.unit}\",\n  \"type\": \"${tag.type}\",\n  \"error\": \"${tag.error}\"\n}",
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "mqtt-v2-edge",
				Source: "MQTT-Parser",
				Group:  "telemetry",
				Params: &nb.SubscriptionParams{
					Topic:      "${prefix}/${device}/data",
					StaticTags: map[string]any{"area": "A1"},
				},
			})

			// Sparkplug B Edge Node
			_, _ = engine.CreateNode("sparkplugb-edge", "Sparkplug B")
			_ = engine.SetNodeSetting("sparkplugb-edge", map[string]any{
				"client-id":           "demo-spb-edge",
				"group-id":            "demoFactory",
				"node-id":             "gw-demo-01",
				"enable-alias":        true,
				"group-path":          true,
				"offline-cache":       true,
				"cache-mem-size":      4,
				"cache-disk-size":     32,
				"cache-sync-interval": 100,
				"host":                *mqttHost,
				"port":                *mqttPort,
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "sparkplugb-edge",
				Source: "MQTT-Parser",
				Group:  "telemetry",
			})

			// OPC UA Server
			_, _ = engine.CreateNode("opcua-server", "OPC UA Server")
			_ = engine.SetNodeSetting("opcua-server", map[string]any{
				"host":            "0.0.0.0",
				"port":            *opcuaPort,
				"allow-anonymous": true,
				"security-policy": "None",
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "opcua-server",
				Source: "MQTT-Parser",
				Group:  "telemetry",
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "opcua-server",
				Source: "PowerMeter-01",
				Group:  "realtime",
			})

			// WebSocket Server
			_, _ = engine.CreateNode("ws-server", "WebSocket")
			_ = engine.SetNodeSetting("ws-server", map[string]any{
				"mode":        1,
				"format":      nb.UploadFormatValues,
				"listen-addr": fmt.Sprintf("0.0.0.0:%d", *wsPort),
				"listen-path": "/ws",
			})
			_ = engine.AddSubscription(nb.Subscription{
				App:    "ws-server",
				Source: "MQTT-Parser",
				Group:  "telemetry",
			})
		}
	}

	// 3. Mount Huma API + embedded 1:1 Neuron Northbound UI onto Gin.
	r := gin.Default()
	webui.MountGin(r, "", engine)

	// Built-in local webhook receiver so you can immediately observe real-time pushed payloads.
	r.POST("/webhook/receive", func(c *gin.Context) {
		body, _ := io.ReadAll(c.Request.Body)
		log.Printf("[Webhook Receiver] %s", string(body))
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	// 4. Simulate your existing MQTT parser pushing parsed real-time data every 2 seconds.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		seq := 0
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-ticker.C:
				seq++
				errs := map[string]int(nil)
				if seq%5 == 0 {
					errs = map[string]int{"vibration_sensor": 3001}
				}
				engine.Publish(nb.DataFrame{
					Source:    "MQTT-Parser",
					Group:     "telemetry",
					Timestamp: t,
					Values: map[string]any{
						"temperature": math.Round((25.0+5.0*math.Sin(float64(seq)/5.0))*100) / 100,
						"pressure":    math.Round((101.3+float64(seq%10)*0.1)*10) / 10,
						"seq":         seq,
					},
					Errors: errs,
					Metas: map[string]map[string]any{
						"temperature": {"unit": "℃", "q": 192, "desc": "主轴温度", "source_timestamp": t.Add(-15 * time.Millisecond).UnixMilli()},
						"pressure":    {"unit": "kPa", "q": 192, "desc": "系统压力", "source_timestamp": t.Add(-10 * time.Millisecond).UnixMilli()},
						"seq":         {"desc": "采样序号"},
					},
				})
				engine.PublishValues("Workshop-A", "metrics", map[string]any{
					"rpm":     1400 + (seq%5)*10,
					"running": true,
				})
				engine.PublishValues("PowerMeter-01", "realtime", map[string]any{
					"voltage": 220.5,
					"current": math.Round((12.3+float64(seq%4)*0.2)*10) / 10,
				})
			}
		}
	}()

	srv := &http.Server{
		Addr:    *addr,
		Handler: r,
	}

	go func() {
		log.Printf("Northbound 1:1 UI:    http://127.0.0.1%s/", *addr)
		log.Printf("Huma OpenAPI Docs:    http://127.0.0.1%s/docs", *addr)
		log.Printf("OpenAPI 3.1 Spec:     http://127.0.0.1%s/openapi.json", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
