package ekuiper

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed ekuiper.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

type plugin struct{}

// New returns the built-in 1:1 Neuron-compatible eKuiper northbound plugin
// (listens on TCP host:port and streams JSON frames to connected rule-engine clients).
func New() nb.Plugin { return &plugin{} }

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "eKuiper",
		SchemaName:       "ekuiper",
		Description:      "LF Edge eKuiper integration plugin (TCP JSON stream).",
		DescriptionZh:    "LF Edge eKuiper 一体化插件（监听本地 TCP 推送实时 JSON 流）",
		Kind:             nb.PluginKindSystem,
		SupportsTopic:    false,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField { return parsedSchema }

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{
		nodeName: nodeName,
		hooks:    hooks,
		conns:    make(map[net.Conn]struct{}),
	}
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu       sync.RWMutex
	host     string
	port     int
	listener net.Listener
	conns    map[net.Conn]struct{}
	linked   atomic.Bool
}

func (i *instance) ApplyConfig(params map[string]any) error {
	host := strings.TrimSpace(nb.ConfigString(params, "host", "0.0.0.0"))
	port := nb.ConfigInt(params, "port", 7081)
	if port < 1024 || port > 65535 {
		return fmt.Errorf("port must be between 1024 and 65535, got %d", port)
	}
	i.mu.Lock()
	i.host = host
	i.port = port
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.Lock()
	addr := fmt.Sprintf("%s:%d", i.host, i.port)
	i.mu.Unlock()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("ekuiper listen %s: %w", addr, err)
	}
	i.mu.Lock()
	i.listener = ln
	i.mu.Unlock()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			i.mu.Lock()
			i.conns[conn] = struct{}{}
			i.mu.Unlock()
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
		}
	}()

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	return nil
}

func (i *instance) Stop() error {
	i.mu.Lock()
	ln := i.listener
	i.listener = nil
	conns := i.conns
	i.conns = make(map[net.Conn]struct{})
	i.mu.Unlock()

	i.linked.Store(false)
	if ln != nil {
		_ = ln.Close()
	}
	for c := range conns {
		_ = c.Close()
	}
	return nil
}

func (i *instance) Publish(_ context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	payload, err := nb.FormatPayload(nb.UploadFormatValues, "", true, frame, sub)
	if err != nil {
		if errors.Is(err, nb.ErrSkipPublish) {
			return nil
		}
		return err
	}
	line := append(payload, '\n')

	i.mu.RLock()
	addr := fmt.Sprintf("tcp://%s:%d", i.host, i.port)
	targets := make([]net.Conn, 0, len(i.conns))
	for c := range i.conns {
		targets = append(targets, c)
	}
	i.mu.RUnlock()

	if len(targets) == 0 {
		err := errors.New("no eKuiper client connected")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(addr, payload, err)
		}
		return err
	}

	var dead []net.Conn
	sent := 0
	for _, c := range targets {
		_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Write(line); err != nil {
			dead = append(dead, c)
		} else {
			sent++
			if i.hooks.OnSendBytes != nil {
				i.hooks.OnSendBytes(int64(len(line)))
			}
		}
	}

	if len(dead) > 0 {
		i.mu.Lock()
		for _, c := range dead {
			delete(i.conns, c)
			_ = c.Close()
		}
		remaining := len(i.conns)
		i.mu.Unlock()
		if remaining == 0 {
			i.linked.Store(false)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateDisconnected)
			}
		}
	}

	if i.hooks.OnSentMessage != nil {
		var sendErr error
		if sent == 0 {
			sendErr = errors.New("failed writing to eKuiper client")
		}
		i.hooks.OnSentMessage(addr, payload, sendErr)
	}
	return nil
}

func (i *instance) LinkState() nb.LinkState {
	if i.linked.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return []nb.MetricItem{
		{Key: "listen_addr", Label: "listen_addr", Value: fmt.Sprintf("%s:%d", i.host, i.port)},
		{Key: "connected_clients", Label: "connected_clients", Value: len(i.conns)},
	}
}
