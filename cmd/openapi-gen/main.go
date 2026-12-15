package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/api"
	"github.com/PaienNate/neuronb-go/plugins/ekuiper"
	"github.com/PaienNate/neuronb-go/plugins/kafka"
	"github.com/PaienNate/neuronb-go/plugins/monitor"
	"github.com/PaienNate/neuronb-go/plugins/mqtt"
	"github.com/PaienNate/neuronb-go/plugins/mqttv2"
	"github.com/PaienNate/neuronb-go/plugins/webhook"
)

func main() {
	outPath := flag.String("out", "openapi.json", "output OpenAPI 3.1 JSON file path")
	flag.Parse()

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	engine, err := nb.New(nb.WithPlugins(
		monitor.New(),
		mqtt.New(),
		mqttv2.New(),
		mqtt.NewAWSIoT(),
		mqtt.NewAzureIoT(),
		kafka.New(),
		ekuiper.New(),
		webhook.New(),
	))
	if err != nil {
		fmt.Fprintf(os.Stderr, "init engine: %v\n", err)
		os.Exit(1)
	}
	defer engine.Close()

	hAPI := api.MountGin(r, "", engine)
	spec, err := json.MarshalIndent(hAPI.OpenAPI(), "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal openapi: %v\n", err)
		os.Exit(1)
	}
	if err := os.WriteFile(*outPath, spec, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", *outPath, err)
		os.Exit(1)
	}
	fmt.Printf("wrote OpenAPI spec to %s (%d bytes)\n", *outPath, len(spec))
}
