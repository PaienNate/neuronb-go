package main

import (
	"context"
	_ "embed"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/neuroncompat"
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

//go:embed source.html
var sourcePageHTML []byte

const (
	demoPLCDevID  = "siemens_s7_1200_817b8d655368430b"
	demoHostDevID = "middle_industry_host_security_guard_system_a2fe463065cdb7ab"
	demoWellDevID = "oil_well_pump_3f9a1c2d4e5f6789"
)

func main() {
	addr := flag.String("addr", ":7001", "HTTP listen address for A11 Northbound demo")
	a11Broker := flag.String("a11-broker", "tcp://127.0.0.1:11883", "Default A11 MQTT broker URL (overridable live on /source)")
	a11User := flag.String("a11-user", "", "Default A11 MQTT username")
	a11Pass := flag.String("a11-pass", "", "Default A11 MQTT password")
	a11Topic := flag.String("a11-topic", A11DataTopic, "Default A11 telemetry subscription topic")
	nbMQTTHost := flag.String("nb-mqtt-host", "127.0.0.1", "Default northbound target MQTT broker host")
	nbMQTTPort := flag.Int("nb-mqtt-port", 11883, "Default northbound target MQTT broker port")
	opcuaPort := flag.Int("opcua-port", 4841, "Demo OPC UA Server listen port")
	stateFile := flag.String("state", "./a11-northbound-data.json", "JSON persistence file path")
	sourceCfgFile := flag.String("source-config", "./a11-source-config.json", "A11 MQTT source config persistence file path")
	cacheDir := flag.String("cache-dir", "./a11-cache", "Disk WAL offline cache directory")
	autoType := flag.Bool("auto-type", true, "Convert numeric/boolean A11 val strings to native float64/int64/bool")
	simulate := flag.Bool("simulate", true, "Simulate A11 edge gateways publishing v1/+/+/+/data (toggleable live on /source)")
	authToken := flag.String("auth-token", "", "Optional Bearer/X-Token secret to demonstrate host auth middleware")
	compatEnabled := flag.Bool("compat-enabled", true, "Mount optional NeuronEX-compatible gateway routes (/api/login, /api/neuron/*, /api/ekuiper/*)")
	compatPrefix := flag.String("compat-prefix", "/neuronex", "Route prefix for the NeuronEX-compatible gateway")
	compatUser := flag.String("compat-user", "admin", "Username for the NeuronEX-compatible /api/login endpoint")
	compatPass := flag.String("compat-pass", os.Getenv("A11_COMPAT_PASS"), "Password for the NeuronEX-compatible /api/login endpoint (or A11_COMPAT_PASS env); empty disables mounting")
	compatEKuiperAPI := flag.String("compat-ekuiper-api", "http://127.0.0.1:9081", "eKuiper REST API base URL proxied by the NeuronEX-compatible gateway")
	compatEKuiperPort := flag.Int("compat-ekuiper-port", 7081, "NNG pair0 listen port for the auto-provisioned DataProcessing eKuiper app")
	flag.Parse()

	// 1. Initialize Northbound Engine with durable zero-CGO Disk WAL offline cache.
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
		nb.WithQueueSize(2048),
	)
	if err != nil {
		log.Fatalf("init northbound engine: %v", err)
	}
	defer engine.Close()

	// 2. Start runtime-reconfigurable A11 v1/+/+/+/data MQTT Bridge.
	bridge := NewA11Bridge(engine, *sourceCfgFile, A11SourceConfig{
		BrokerURL:        *a11Broker,
		Username:         *a11User,
		Password:         *a11Pass,
		Topic:            *a11Topic,
		AutoConvertTypes: *autoType,
		Simulate:         *simulate,
	})
	if err := bridge.Start(); err != nil {
		// Do not crash on startup if default broker is unreachable; user can configure a live broker on /source.
		log.Printf("[A11Bridge] initial connect failed (configure on /source): %v", err)
	}
	defer bridge.Stop()

	// 3. Seed ready-to-run A11 Northbound Apps on first start.
	if len(engine.ListNodes()) <= 1 {
		seedA11NorthboundApps(engine, *addr, *nbMQTTHost, *nbMQTTPort, *opcuaPort)
	}

	// 4. Mount Huma OpenAPI + 1:1 Neuron Web UI + 5 HTTP Read/Write APIs on Gin.
	r := gin.Default()
	var mountOpts []webui.MountOption
	if *authToken != "" {
		mountOpts = append(mountOpts, webui.WithAuthMiddleware(func(c *gin.Context) {
			tok := c.GetHeader("x-token")
			if tok == "" {
				tok = c.GetHeader("Authorization")
			}
			if tok != *authToken && tok != "Bearer "+*authToken {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing or invalid host token"})
				return
			}
			c.Next()
		}))
	}
	webui.MountGin(r, "", engine, mountOpts...)

	// 4.5 Optionally mount the NeuronEX-compatible gateway:
	//   POST <prefix>/api/login
	//   GET  <prefix>/api/neuron/*   (devices/groups/tags/subscriptions)
	//   ANY  <prefix>/api/ekuiper/*  (reverse proxy to compat-ekuiper-api)
	if *compatEnabled {
		if *compatPass == "" {
			log.Printf("[A11 Compat] disabled: set -compat-pass or A11_COMPAT_PASS to enable the NeuronEX-compatible gateway")
		} else {
			compatAuth, err := neuroncompat.NewStaticAuth(neuroncompat.StaticAuthConfig{
				Username: *compatUser,
				Password: *compatPass,
				Role:     "Administrator",
			})
			if err != nil {
				log.Fatalf("[A11 Compat] invalid auth config: %v", err)
			}
			if _, err := neuroncompat.MountGin(r, *compatPrefix, engine, neuroncompat.Options{
				Auth:                     compatAuth,
				EKuiperAPI:               *compatEKuiperAPI,
				EKuiperTimeout:           15 * time.Second,
				AutoProvisionDefaultApp:  true,
				DefaultAppName:           "DataProcessing",
				DefaultEKuiperListenHost: "0.0.0.0",
				DefaultEKuiperListenPort: *compatEKuiperPort,
				DefaultGroupIntervalMs:   1000,
				DefaultProtocol:          "A11 MQTT",
			}); err != nil {
				log.Fatalf("[A11 Compat] mount failed: %v", err)
			}
			log.Printf("[A11 Compat] NeuronEX-compatible API mounted at http://127.0.0.1%s%s -> eKuiper %s", *addr, *compatPrefix, *compatEKuiperAPI)
		}
	}

	// 5. Mount A11 Source MQTT Configuration Page (/source) & management APIs.
	r.GET("/source", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", sourcePageHTML)
	})
	r.GET("/api/a11/source/status", func(c *gin.Context) {
		st := bridge.Status()
		hasPwd := st.Config.Password != ""
		// Never expose raw password over GET responses.
		st.Config.Password = ""
		c.JSON(http.StatusOK, gin.H{
			"config":          st.Config,
			"has_password":    hasPwd,
			"connected":       st.Connected,
			"last_error":      st.LastError,
			"connected_at":    st.ConnectedAt,
			"received_msgs":   st.ReceivedMsgs,
			"parsed_frames":   st.ParsedFrames,
			"parse_errors":    st.ParseErrors,
			"last_msg_at":     st.LastMsgAt,
			"devices":         st.Devices,
			"recent_incoming": st.RecentIncoming,
		})
	})
	r.POST("/api/a11/source/config", func(c *gin.Context) {
		var req struct {
			A11SourceConfig
			KeepPassword bool `json:"keep_password"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请求参数格式错误: " + err.Error()})
			return
		}
		if req.Password == "" && req.KeepPassword {
			req.Password = bridge.Status().Config.Password
		}
		if err := bridge.ApplyConfig(req.A11SourceConfig); err != nil {
			c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	r.POST("/api/a11/source/disconnect", func(c *gin.Context) {
		bridge.Disconnect()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	r.POST("/api/a11/source/clear-recent", func(c *gin.Context) {
		bridge.ClearRecent()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	// Local webhook receiver to observe real-time pushed A11 data.
	r.POST("/webhook/receive", func(c *gin.Context) {
		body, _ := io.ReadAll(c.Request.Body)
		log.Printf("[A11 Webhook Receiver] %s", string(body))
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{Addr: *addr, Handler: r}
	go func() {
		log.Printf("A11 Source Config UI:     http://127.0.0.1%s/source", *addr)
		log.Printf("A11 Northbound 1:1 UI:    http://127.0.0.1%s/", *addr)
		log.Printf("A11 OpenAPI Docs (Huma):  http://127.0.0.1%s/docs", *addr)
		log.Printf("A11 OPC UA Server:        opc.tcp://0.0.0.0:%d", *opcuaPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func seedA11NorthboundApps(engine *nb.Engine, httpAddr, mqttHost string, mqttPort, opcuaPort int) {
	// 1) MQTT v2: showcases A11 gateway_id / model / category via ${properties[...]} + custom time format + WAL offline cache
	_, _ = engine.CreateNode("a11-to-mqtt-v2", "MQTT v2")
	_ = engine.SetNodeSetting("a11-to-mqtt-v2", map[string]any{
		"client-id":           "a11-nb-mqtt-v2",
		"host":                mqttHost,
		"port":                mqttPort,
		"qos":                 1,
		"offline-cache":       true,
		"cache-mem-size":      4,
		"cache-disk-size":     32,
		"cache-sync-interval": 100,
		"topic-prefix":        "northbound/${app}",
		"data-template":       "{\n  \"timestamp\": \"${timestamp}\",\n  \"time_local\": \"${TIME:%Y-%m-%d %H:%M:%S}\",\n  \"gateway_id\": \"${properties[gateway_id]}\",\n  \"category\": \"${properties[category]}\",\n  \"model\": \"${properties[model]}\",\n  \"device\": \"${device}\",\n  \"group\": \"${group}\",\n  \"tags\": \"${tags}\"\n}",
		"tag-template":        "{\n  \"name\": \"${tag.name}\",\n  \"value\": \"${tag.value}\",\n  \"sourceTimestamp\": \"${tag.sourceTimestamp}\",\n  \"quality\": \"${tag.quality}\",\n  \"type\": \"${tag.type}\",\n  \"error\": \"${tag.error}\"\n}",
	})
	for _, s := range []struct{ dev, grp string }{
		{demoPLCDevID, "running_params"},
		{demoHostDevID, "baseline_check"},
		{demoWellDevID, "realtime_status"},
	} {
		_ = engine.AddSubscription(nb.Subscription{
			App:    "a11-to-mqtt-v2",
			Source: s.dev,
			Group:  s.grp,
			Params: &nb.SubscriptionParams{
				Topic: "${prefix}/${device}/${group}/data",
			},
		})
	}

	// 2) MQTT V1: classic Neuron values-format + static_tags + disk WAL cache
	_, _ = engine.CreateNode("a11-to-mqtt-v1", "MQTT")
	_ = engine.SetNodeSetting("a11-to-mqtt-v1", map[string]any{
		"client-id":           "a11-nb-mqtt-v1",
		"host":                mqttHost,
		"port":                mqttPort,
		"qos":                 1,
		"format":              nb.UploadFormatValues,
		"upload-err":          true,
		"offline-cache":       true,
		"cache-mem-size":      4,
		"cache-disk-size":     32,
		"cache-sync-interval": 100,
	})
	_ = engine.AddSubscription(nb.Subscription{
		App:    "a11-to-mqtt-v1",
		Source: demoPLCDevID,
		Group:  "running_params",
		Params: &nb.SubscriptionParams{
			Topic:      "/northbound/a11/plc/running_params",
			StaticTags: map[string]any{"platform": "A11", "region": "Plant-01"},
		},
	})

	// 3) Sparkplug B: UNS standardized Edge Node
	_, _ = engine.CreateNode("a11-to-sparkplugb", "Sparkplug B")
	_ = engine.SetNodeSetting("a11-to-sparkplugb", map[string]any{
		"client-id":           "a11-nb-spb",
		"group-id":            "A11Plant",
		"node-id":             "FT84321554903",
		"enable-alias":        true,
		"group-path":          true,
		"offline-cache":       true,
		"cache-mem-size":      4,
		"cache-disk-size":     32,
		"cache-sync-interval": 100,
		"host":                mqttHost,
		"port":                mqttPort,
	})
	_ = engine.AddSubscription(nb.Subscription{
		App:    "a11-to-sparkplugb",
		Source: demoPLCDevID,
		Group:  "running_params",
	})
	_ = engine.AddSubscription(nb.Subscription{
		App:    "a11-to-sparkplugb",
		Source: demoWellDevID,
		Group:  "realtime_status",
	})

	// 4) OPC UA Server: exposes A11 v1/+/+/+/data as live browseable OPC UA nodes
	_, _ = engine.CreateNode("a11-to-opcua", "OPC UA Server")
	_ = engine.SetNodeSetting("a11-to-opcua", map[string]any{
		"host":            "0.0.0.0",
		"port":            opcuaPort,
		"allow-anonymous": true,
		"security-policy": "None",
	})
	_ = engine.AddSubscription(nb.Subscription{
		App:    "a11-to-opcua",
		Source: demoPLCDevID,
		Group:  "running_params",
	})
	_ = engine.AddSubscription(nb.Subscription{
		App:    "a11-to-opcua",
		Source: demoWellDevID,
		Group:  "realtime_status",
	})

	// 5) Webhook: HTTP POST custom schema to local receiver
	_, _ = engine.CreateNode("a11-to-webhook", "Webhook")
	_ = engine.SetNodeSetting("a11-to-webhook", map[string]any{
		"url":                 fmt.Sprintf("http://127.0.0.1%s/webhook/receive", httpAddr),
		"format":              nb.UploadFormatCustom,
		"schema":              "{\n  \"device\": \"${node}\",\n  \"group\": \"${group}\",\n  \"ts\": \"${timestamp}\",\n  \"values\": \"${tag_values}\",\n  \"static\": \"${static_tag_values}\"\n}",
		"timeout-ms":          3000,
		"offline-cache":       true,
		"cache-mem-size":      2,
		"cache-disk-size":     16,
		"cache-sync-interval": 100,
	})
	_ = engine.AddSubscription(nb.Subscription{
		App:    "a11-to-webhook",
		Source: demoWellDevID,
		Group:  "realtime_status",
		Params: &nb.SubscriptionParams{
			StaticTags: map[string]any{"well_area": "Area-B", "gateway": "FT99001122334"},
		},
	})
}
