package opcuaserver

import (
	"context"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	uaserver "github.com/bamchoh/uastack/server"
	"github.com/bamchoh/uastack/ua"
	"github.com/bamchoh/uastack/uasc"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed opcua-server.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

const neuronNamespaceURI = "urn:neuron:northbound"

// Option configures the OPC UA Server plugin factory.
type Option func(*plugin)

// WithPKIBaseDir overrides the directory under which per-node PKI stores are persisted.
func WithPKIBaseDir(dir string) Option {
	return func(p *plugin) {
		p.pkiBaseDir = dir
	}
}

type plugin struct {
	pkiBaseDir string
}

// New returns the pure-Go, zero-CGO OPC UA Server northbound plugin powered by bamchoh/uastack.
func New(opts ...Option) nb.Plugin {
	p := &plugin{
		pkiBaseDir: filepath.Join(os.TempDir(), "northbound-opcua-pki"),
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "OPC UA Server",
		SchemaName:       "opcua-server",
		Description:      "Northbound OPC UA Server exposing subscribed groups as ns=1;s={source}.{group}.{tag} nodes.",
		DescriptionZh:    "基于纯 Go uastack 的北向 OPC UA Server 插件（供 SCADA / HMI / MES 浏览、订阅与反向写入）",
		Kind:             nb.PluginKindSystem,
		SupportsTopic:    false,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField {
	return parsedSchema
}

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{
		nodeName:   nodeName,
		hooks:      hooks,
		pkiBaseDir: p.pkiBaseDir,
	}
}

type userCredential struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type opcuaConfig struct {
	Host              string
	Port              int
	SecurityPolicy    int
	SecurityMode      int
	AllowAnonymous    bool
	Users             map[string]string
	ServerCert        string
	ServerKey         string
	TrustedCA         string
	TrustedClientCert string
	AutoAcceptCert    bool
}

// uaServerBackend abstracts the underlying pure-Go OPC UA server stack (default: bamchoh/uastack).
// This allows future swap-in of otfabric/go-opcua if legacy deprecated security policies are ever needed.
type uaServerBackend interface {
	Start(ctx context.Context) (boundAddr string, err error)
	Stop() error
	EnsureGroup(source, group string) error
	RemoveGroup(source, group string)
	UpsertTag(source, group, tag string, val any, ts time.Time, status ua.StatusCode, writable bool, static bool) error
	RefreshAccess(source string, isWritable func(source, group, tag string) bool)
	NodeCount() int
}

type instance struct {
	nodeName   string
	hooks      nb.RuntimeHooks
	pkiBaseDir string

	mu        sync.RWMutex
	cfg       opcuaConfig
	backend   uaServerBackend
	boundAddr string
	subs      map[string]nb.Subscription // key: source + "\x00" + group
	running   atomic.Bool
}

func (i *instance) ApplyConfig(params map[string]any) error {
	host := strings.TrimSpace(nb.ConfigString(params, "host", "127.0.0.1"))
	if host == "" {
		return errors.New("host is required")
	}
	port := nb.ConfigInt(params, "port", 4840)
	if port < 0 || port > 65535 {
		return fmt.Errorf("invalid port: %d", port)
	}
	policy := nb.ConfigInt(params, "security-policy", 0)
	if policy < 0 || policy > 4 {
		return fmt.Errorf("invalid security-policy: %d", policy)
	}
	secMode := nb.ConfigInt(params, "security-mode", 2)
	if secMode != 1 && secMode != 2 {
		secMode = 2
	}
	allowAnon := nb.ConfigBool(params, "allow-anonymous", true)

	usersMap := make(map[string]string)
	if rawUsers, ok := params["users"]; ok && rawUsers != nil {
		if err := parseUsersParam(rawUsers, usersMap); err != nil {
			return fmt.Errorf("invalid users JSON: %w", err)
		}
	}
	if !allowAnon && len(usersMap) == 0 {
		return errors.New("at least one user must be configured when anonymous access is disabled")
	}

	serverCert := nb.ConfigString(params, "server-cert", "")
	serverKey := nb.ConfigString(params, "server-key", "")
	if (serverCert != "" && serverKey == "") || (serverCert == "" && serverKey != "") {
		return errors.New("server-cert and server-key must be provided together")
	}
	trustedCA := nb.ConfigString(params, "trusted-ca", "")
	trustedClient := nb.ConfigString(params, "trusted-client-cert", "")
	for label, raw := range map[string]string{
		"server-cert":         serverCert,
		"trusted-ca":          trustedCA,
		"trusted-client-cert": trustedClient,
	} {
		if strings.TrimSpace(raw) != "" {
			if _, err := parseCertDER(raw); err != nil {
				return fmt.Errorf("invalid %s: %w", label, err)
			}
		}
	}

	cfg := opcuaConfig{
		Host:              host,
		Port:              port,
		SecurityPolicy:    policy,
		SecurityMode:      secMode,
		AllowAnonymous:    allowAnon,
		Users:             usersMap,
		ServerCert:        serverCert,
		ServerKey:         serverKey,
		TrustedCA:         trustedCA,
		TrustedClientCert: trustedClient,
		AutoAcceptCert:    nb.ConfigBool(params, "auto-accept-cert", false),
	}

	i.mu.Lock()
	i.cfg = cfg
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.RLock()
	cfg := i.cfg
	i.mu.RUnlock()

	pkiDir := filepath.Join(i.pkiBaseDir, sanitizePathSegment(i.nodeName))
	if err := preparePKIDir(pkiDir, cfg); err != nil {
		return fmt.Errorf("prepare OPC UA PKI: %w", err)
	}

	backend, err := newUastackBackend(i.nodeName, pkiDir, cfg, i.hooks)
	if err != nil {
		return err
	}
	boundAddr, err := backend.Start(ctx)
	if err != nil {
		return err
	}

	i.mu.Lock()
	i.backend = backend
	i.boundAddr = boundAddr
	if i.subs == nil {
		i.subs = make(map[string]nb.Subscription)
	}
	i.mu.Unlock()

	i.running.Store(true)
	if i.hooks.OnLinkChange != nil {
		i.hooks.OnLinkChange(nb.LinkStateConnected)
	}
	return nil
}

func (i *instance) Stop() error {
	i.mu.Lock()
	backend := i.backend
	i.backend = nil
	i.boundAddr = ""
	i.mu.Unlock()

	i.running.Store(false)
	if backend != nil {
		return backend.Stop()
	}
	return nil
}

// EndpointURL returns the active opc.tcp:// endpoint URL (useful for tests with port 0).
func (i *instance) EndpointURL() string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if i.boundAddr == "" {
		return ""
	}
	return "opc.tcp://" + i.boundAddr
}

// OnSubscriptionsChanged implements nb.SubscriptionObserver.
// Only subscribed (source, group) pairs are exposed in the OPC UA address space.
func (i *instance) OnSubscriptionsChanged(subs []nb.Subscription) {
	i.mu.Lock()
	backend := i.backend
	oldSubs := i.subs
	newSubs := make(map[string]nb.Subscription, len(subs))
	for _, s := range subs {
		newSubs[subKey(s.Source, s.Group)] = s
	}
	i.subs = newSubs
	i.mu.Unlock()

	if backend == nil {
		return
	}

	// Remove unsubscribed groups from address space.
	for k, old := range oldSubs {
		if _, exists := newSubs[k]; !exists {
			backend.RemoveGroup(old.Source, old.Group)
		}
	}

	// Ensure subscribed groups exist and seed them with latest cached frames + static tags.
	for _, s := range subs {
		_ = backend.EnsureGroup(s.Source, s.Group)
		if i.hooks.ReadLatest != nil {
			if frame, ok := i.hooks.ReadLatest(s.Source, s.Group); ok {
				i.applyFrameToBackend(backend, frame, s)
				continue
			}
		}
		if s.Params != nil && len(s.Params.StaticTags) > 0 {
			now := time.Now()
			for k, v := range s.Params.StaticTags {
				_ = backend.UpsertTag(s.Source, s.Group, k, v, now, ua.StatusGood, false, true)
			}
		}
	}
}

// OnWriteAccessChanged implements nb.WriteAccessObserver so OPC UA node AccessLevel
// updates immediately whenever OnWrite, OnSourceWrite, SetWritableTags, or SetTagWritable changes.
func (i *instance) OnWriteAccessChanged(source string) {
	i.mu.RLock()
	backend := i.backend
	i.mu.RUnlock()
	if backend == nil {
		return
	}
	backend.RefreshAccess(source, func(src, grp, tag string) bool {
		return i.resolveTagWritable(src, grp, tag, nil)
	})
}

func (i *instance) resolveTagWritable(source, group, tag string, meta map[string]any) bool {
	if i.hooks.IsTagWritable != nil {
		return i.hooks.IsTagWritable(source, group, tag)
	}
	// Standalone instance without an Engine: read-only if no OnWrite hook is wired.
	if i.hooks.OnWrite == nil {
		return false
	}
	if w, specified := nb.ParseTagWritableMeta(meta); specified {
		return w
	}
	return true
}

func (i *instance) Publish(_ context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	backend := i.backend
	boundAddr := i.boundAddr
	i.mu.RUnlock()

	if backend == nil {
		return errors.New("opc ua server is not running")
	}

	updated := i.applyFrameToBackend(backend, frame, sub)
	if i.hooks.OnSendBytes != nil && updated > 0 {
		i.hooks.OnSendBytes(int64(updated * 32))
	}
	if i.hooks.OnSentMessage != nil && updated > 0 {
		summary := fmt.Sprintf(`{"source":%q,"group":%q,"nodes_updated":%d}`, frame.Source, frame.Group, updated)
		i.hooks.OnSentMessage("opc.tcp://"+boundAddr, []byte(summary), nil)
	}
	return nil
}

func (i *instance) applyFrameToBackend(backend uaServerBackend, frame nb.DataFrame, sub nb.Subscription) int {
	updated := 0
	ts := frame.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}

	keys := make([]string, 0, len(frame.Values))
	for k := range frame.Values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		writable := i.resolveTagWritable(frame.Source, frame.Group, k, frame.Metas[k])
		if err := backend.UpsertTag(frame.Source, frame.Group, k, frame.Values[k], ts, ua.StatusGood, writable, false); err == nil {
			updated++
		}
	}

	errKeys := make([]string, 0, len(frame.Errors))
	for k := range frame.Errors {
		errKeys = append(errKeys, k)
	}
	sort.Strings(errKeys)
	for _, k := range errKeys {
		writable := i.resolveTagWritable(frame.Source, frame.Group, k, frame.Metas[k])
		if err := backend.UpsertTag(frame.Source, frame.Group, k, int32(frame.Errors[k]), ts, ua.StatusBad, writable, false); err == nil {
			updated++
		}
	}

	if sub.Params != nil && len(sub.Params.StaticTags) > 0 {
		sKeys := make([]string, 0, len(sub.Params.StaticTags))
		for k := range sub.Params.StaticTags {
			sKeys = append(sKeys, k)
		}
		sort.Strings(sKeys)
		for _, k := range sKeys {
			if err := backend.UpsertTag(frame.Source, frame.Group, k, sub.Params.StaticTags[k], ts, ua.StatusGood, false, true); err == nil {
				updated++
			}
		}
	}
	return updated
}

func (i *instance) LinkState() nb.LinkState {
	if i.running.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	backend := i.backend
	boundAddr := i.boundAddr
	i.mu.RUnlock()
	if backend == nil {
		return nil
	}
	return []nb.MetricItem{
		{Key: "endpoint_url", Label: "endpoint_url", Value: "opc.tcp://" + boundAddr},
		{Key: "exposed_nodes", Label: "exposed_nodes", Value: backend.NodeCount()},
	}
}

// --- uastack backend implementation ---

type groupNodeRecord struct {
	groupNodeID ua.NodeId
	tags        map[string]ua.NodeId
	tagTypes    map[string]ua.TypeID
	tagWritable map[string]bool
	tagStatic   map[string]bool
}

type sourceNodeRecord struct {
	sourceNodeID ua.NodeId
	groups       map[string]*groupNodeRecord
}

type uastackBackend struct {
	nodeName string
	cfg      opcuaConfig
	pkiDir   string
	hooks    nb.RuntimeHooks

	mu         sync.Mutex
	srv        *uaserver.Server
	ln         net.Listener
	nsIdx      uint16
	rootNodeID ua.NodeId
	sources    map[string]*sourceNodeRecord
	wg         sync.WaitGroup
}

func newUastackBackend(nodeName, pkiDir string, cfg opcuaConfig, hooks nb.RuntimeHooks) (*uastackBackend, error) {
	return &uastackBackend{
		nodeName: nodeName,
		cfg:      cfg,
		pkiDir:   pkiDir,
		hooks:    hooks,
		sources:  make(map[string]*sourceNodeRecord),
	}, nil
}

func (b *uastackBackend) Start(ctx context.Context) (string, error) {
	listenAddr := fmt.Sprintf("%s:%d", b.cfg.Host, b.cfg.Port)
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", fmt.Errorf("opcua listen %s: %w", listenAddr, err)
	}
	actualPort := b.cfg.Port
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		actualPort = tcpAddr.Port
	}
	advertiseHost, hosts := resolveEndpointHostAndSANs(b.cfg.Host)
	endpointHostPort := net.JoinHostPort(advertiseHost, strconv.Itoa(actualPort))

	secCfg := buildSecurityConfig(b.cfg.SecurityPolicy, b.cfg.SecurityMode)
	tokens := make([]uaserver.UserTokenType, 0, 2)
	if b.cfg.AllowAnonymous {
		tokens = append(tokens, uaserver.UserTokenAnonymous)
	}
	if len(b.cfg.Users) > 0 {
		tokens = append(tokens, uaserver.UserTokenUserName)
	}
	if len(tokens) == 0 {
		tokens = append(tokens, uaserver.UserTokenAnonymous)
	}

	usersCopy := make(map[string]string, len(b.cfg.Users))
	for k, v := range b.cfg.Users {
		usersCopy[k] = v
	}

	uCfg := uaserver.Config{
		ApplicationURI:  fmt.Sprintf("urn:neuron:northbound:%s", sanitizePathSegment(b.nodeName)),
		ApplicationName: fmt.Sprintf("Neuron OPC UA Server (%s)", b.nodeName),
		ProductURI:      "urn:neuron:northbound-kit",
		ListenAddr:      ln.Addr().String(),
		EndpointURL:     "opc.tcp://" + endpointHostPort,
		Hostnames:       hosts,
		Security:        secCfg,
		UserTokens:      tokens,
		PKIDir:          b.pkiDir,
		AutoAcceptUntrustedCertificates: b.cfg.AutoAcceptCert,
	}
	if len(usersCopy) > 0 {
		uCfg.AuthenticateUser = func(user, password string) bool {
			expected, ok := usersCopy[user]
			return ok && expected == password
		}
	}

	srv, err := uaserver.New(uCfg)
	if err != nil {
		_ = ln.Close()
		return "", fmt.Errorf("init uastack server: %w", err)
	}

	as := srv.AddressSpace()
	// OPC UA reserves namespace 1 for the server's own ApplicationURI, matching EMQX Neuron's ns=1;s=... convention.
	nsIdx := as.RegisterNamespace(uCfg.ApplicationURI)
	rootID := ua.NewStringNodeId(nsIdx, "Neuron")
	if _, err := as.AddFolder(uaserver.ObjectsFolder, rootID, ua.NewQualifiedName(nsIdx, "Neuron")); err != nil {
		_ = srv.Close()
		_ = ln.Close()
		return "", fmt.Errorf("create Neuron root folder: %w", err)
	}

	b.mu.Lock()
	b.srv = srv
	b.ln = ln
	b.nsIdx = nsIdx
	b.rootNodeID = rootID
	b.mu.Unlock()

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		_ = srv.Serve(ln)
	}()

	go func() {
		<-ctx.Done()
		_ = srv.Close()
		_ = ln.Close()
	}()

	return endpointHostPort, nil
}

// resolveEndpointHostAndSANs returns a clean routable host for OPC UA GetEndpoints (avoiding
// wildcard "[::]" / "0.0.0.0" hostname-mismatch popups in UaExpert) plus SAN hostnames/IPs.
func resolveEndpointHostAndSANs(cfgHost string) (string, []string) {
	seen := make(map[string]struct{})
	var sans []string
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" || h == "0.0.0.0" || h == "::" {
			return
		}
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			sans = append(sans, h)
		}
	}
	add("localhost")
	add("127.0.0.1")
	if hn, err := os.Hostname(); err == nil {
		add(hn)
	}

	var preferredIP string
	if ifaces, err := net.Interfaces(); err == nil {
		for _, iface := range ifaces {
			if (iface.Flags&net.FlagUp) == 0 || (iface.Flags&net.FlagLoopback) != 0 {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			for _, a := range addrs {
				var ip net.IP
				switch v := a.(type) {
				case *net.IPNet:
					ip = v.IP
				case *net.IPAddr:
					ip = v.IP
				}
				if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
					continue
				}
				if ip4 := ip.To4(); ip4 != nil {
					s := ip4.String()
					add(s)
					if preferredIP == "" && !strings.HasPrefix(iface.Name, "docker") && !strings.HasPrefix(iface.Name, "br-") && !strings.HasPrefix(iface.Name, "veth") {
						preferredIP = s
					}
				}
			}
		}
	}

	cfgHost = strings.TrimSpace(cfgHost)
	if cfgHost != "" && cfgHost != "0.0.0.0" && cfgHost != "::" {
		add(cfgHost)
		return cfgHost, sans
	}
	if preferredIP != "" {
		return preferredIP, sans
	}
	for _, h := range sans {
		if ip := net.ParseIP(h); ip != nil && ip.To4() != nil && !ip.IsLoopback() {
			return h, sans
		}
	}
	return "127.0.0.1", sans
}

func (b *uastackBackend) Stop() error {
	b.mu.Lock()
	srv := b.srv
	ln := b.ln
	b.srv = nil
	b.ln = nil
	clear(b.sources)
	b.mu.Unlock()

	var err error
	if srv != nil {
		err = srv.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
	b.wg.Wait()
	return err
}

func (b *uastackBackend) EnsureGroup(source, group string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.srv == nil {
		return errors.New("server not started")
	}
	_, err := b.ensureGroupLocked(source, group)
	return err
}

func (b *uastackBackend) ensureGroupLocked(source, group string) (*groupNodeRecord, error) {
	as := b.srv.AddressSpace()
	srcRec, ok := b.sources[source]
	if !ok {
		srcID := ua.NewStringNodeId(b.nsIdx, source)
		if _, err := as.AddFolder(b.rootNodeID, srcID, ua.NewQualifiedName(b.nsIdx, source)); err != nil {
			return nil, err
		}
		srcRec = &sourceNodeRecord{
			sourceNodeID: srcID,
			groups:       make(map[string]*groupNodeRecord),
		}
		b.sources[source] = srcRec
	}

	grpRec, ok := srcRec.groups[group]
	if !ok {
		grpID := ua.NewStringNodeId(b.nsIdx, source+"."+group)
		if _, err := as.AddFolder(srcRec.sourceNodeID, grpID, ua.NewQualifiedName(b.nsIdx, group)); err != nil {
			return nil, err
		}
		grpRec = &groupNodeRecord{
			groupNodeID: grpID,
			tags:        make(map[string]ua.NodeId),
			tagTypes:    make(map[string]ua.TypeID),
			tagWritable: make(map[string]bool),
			tagStatic:   make(map[string]bool),
		}
		srcRec.groups[group] = grpRec
	}
	return grpRec, nil
}

func (b *uastackBackend) RemoveGroup(source, group string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.srv == nil {
		return
	}
	srcRec, ok := b.sources[source]
	if !ok {
		return
	}
	grpRec, ok := srcRec.groups[group]
	if !ok {
		return
	}
	as := b.srv.AddressSpace()
	for _, tagNID := range grpRec.tags {
		as.DeleteNode(tagNID)
	}
	as.DeleteNode(grpRec.groupNodeID)
	delete(srcRec.groups, group)

	if len(srcRec.groups) == 0 {
		as.DeleteNode(srcRec.sourceNodeID)
		delete(b.sources, source)
	}
}

func (b *uastackBackend) addVariableLocked(as *uaserver.AddressSpace, parent ua.NodeId, nid ua.NodeId, source, group, tag string, variant ua.Variant, writable bool) error {
	access := uaserver.AccessCurrentRead
	if writable {
		access |= uaserver.AccessCurrentWrite
	}
	node, err := as.AddVariable(
		parent,
		nid,
		ua.NewQualifiedName(b.nsIdx, tag),
		variant,
		uaserver.VariableOptions{AccessLevel: access},
	)
	if err != nil {
		return err
	}
	if writable {
		srcName, grpName, tagName := source, group, tag
		node.OnWrite = func(_ uaserver.ReadContext, dv ua.DataValue) ua.StatusCode {
			if b.hooks.OnWrite == nil {
				return ua.StatusBadNotWritable
			}
			if err := b.hooks.OnWrite(nb.WriteRequest{
				App:    b.nodeName,
				Source: srcName,
				Group:  grpName,
				Tag:    tagName,
				Value:  dv.Value.Value(),
			}); err != nil {
				if errors.Is(err, nb.ErrTagNotWritable) || errors.Is(err, nb.ErrWriteNotSupported) {
					return ua.StatusBadNotWritable
				}
				return ua.StatusBadInternalError
			}
			return ua.StatusGood
		}
	}
	return nil
}

func (b *uastackBackend) UpsertTag(source, group, tag string, val any, ts time.Time, status ua.StatusCode, writable bool, static bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.srv == nil {
		return errors.New("server not started")
	}

	grpRec, err := b.ensureGroupLocked(source, group)
	if err != nil {
		return err
	}

	as := b.srv.AddressSpace()
	nid, exists := grpRec.tags[tag]
	variant := toUAVariant(val)

	if !exists {
		nid = ua.NewStringNodeId(b.nsIdx, fmt.Sprintf("%s.%s.%s", source, group, tag))
		if err := b.addVariableLocked(as, grpRec.groupNodeID, nid, source, group, tag, variant, writable); err != nil {
			return err
		}
		grpRec.tags[tag] = nid
		grpRec.tagTypes[tag] = variant.Type()
		grpRec.tagWritable[tag] = writable
		grpRec.tagStatic[tag] = static
	} else {
		variant = coerceVariant(val, grpRec.tagTypes[tag])
		if grpRec.tagWritable[tag] != writable {
			as.DeleteNode(nid)
			if err := b.addVariableLocked(as, grpRec.groupNodeID, nid, source, group, tag, variant, writable); err != nil {
				delete(grpRec.tags, tag)
				delete(grpRec.tagTypes, tag)
				delete(grpRec.tagWritable, tag)
				delete(grpRec.tagStatic, tag)
				return err
			}
			grpRec.tagWritable[tag] = writable
		}
		if static {
			grpRec.tagStatic[tag] = true
		}
	}

	dv := ua.DataValue{
		Value:           variant,
		Status:          status,
		SourceTimestamp: ts,
		ServerTimestamp: time.Now(),
	}
	return as.SetDataValue(nid, dv)
}

func (b *uastackBackend) RefreshAccess(source string, isWritable func(source, group, tag string) bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.srv == nil || isWritable == nil {
		return
	}
	as := b.srv.AddressSpace()
	refreshSource := func(srcName string, srcRec *sourceNodeRecord) {
		for grpName, grpRec := range srcRec.groups {
			for tagName, nid := range grpRec.tags {
				wantWritable := false
				if !grpRec.tagStatic[tagName] {
					wantWritable = isWritable(srcName, grpName, tagName)
				}
				if grpRec.tagWritable[tagName] == wantWritable {
					continue
				}
				dv, err := as.Value(nid)
				if err != nil {
					continue
				}
				as.DeleteNode(nid)
				if err := b.addVariableLocked(as, grpRec.groupNodeID, nid, srcName, grpName, tagName, dv.Value, wantWritable); err != nil {
					delete(grpRec.tags, tagName)
					delete(grpRec.tagTypes, tagName)
					delete(grpRec.tagWritable, tagName)
					delete(grpRec.tagStatic, tagName)
					continue
				}
				grpRec.tagWritable[tagName] = wantWritable
				_ = as.SetDataValue(nid, dv)
			}
		}
	}
	if source != "" {
		if srcRec, ok := b.sources[source]; ok {
			refreshSource(source, srcRec)
		}
		return
	}
	for srcName, srcRec := range b.sources {
		refreshSource(srcName, srcRec)
	}
}

func (b *uastackBackend) NodeCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, src := range b.sources {
		for _, grp := range src.groups {
			n += len(grp.tags)
		}
	}
	return n
}

func buildSecurityConfig(policyIdx, modeIdx int) []uaserver.SecurityConfig {
	mode := ua.MessageSecurityModeSignAndEncrypt
	if modeIdx == 1 {
		mode = ua.MessageSecurityModeSign
	}
	switch policyIdx {
	case 1:
		return []uaserver.SecurityConfig{{
			PolicyURI: uasc.SecurityPolicyBasic256Sha256,
			Modes:     []ua.MessageSecurityMode{mode},
		}}
	case 2:
		return []uaserver.SecurityConfig{{
			PolicyURI: uasc.SecurityPolicyAes128Sha256RsaOaep,
			Modes:     []ua.MessageSecurityMode{mode},
		}}
	case 3:
		return []uaserver.SecurityConfig{{
			PolicyURI: uasc.SecurityPolicyAes256Sha256RsaPss,
			Modes:     []ua.MessageSecurityMode{mode},
		}}
	case 4:
		return []uaserver.SecurityConfig{{
			PolicyURI: uasc.SecurityPolicyEccNistP256,
			Modes:     []ua.MessageSecurityMode{mode},
		}}
	default:
		return []uaserver.SecurityConfig{{
			PolicyURI: uasc.SecurityPolicyNone,
			Modes:     []ua.MessageSecurityMode{ua.MessageSecurityModeNone},
		}}
	}
}

func toUAVariant(v any) ua.Variant {
	switch val := v.(type) {
	case bool, int8, uint8, int16, uint16, int32, uint32, int64, uint64, float32, float64, string, time.Time:
		return ua.NewVariant(val)
	case int:
		return ua.NewVariant(int64(val))
	case uint:
		return ua.NewVariant(uint64(val))
	case json.Number:
		if strings.ContainsAny(val.String(), ".eE") {
			if f, err := val.Float64(); err == nil {
				return ua.NewVariant(f)
			}
		} else if n, err := val.Int64(); err == nil {
			return ua.NewVariant(n)
		}
		return ua.NewVariant(val.String())
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return ua.NewVariant(fmt.Sprint(val))
		}
		return ua.NewVariant(string(b))
	}
}

func coerceVariant(v any, targetType ua.TypeID) ua.Variant {
	candidate := toUAVariant(v)
	if candidate.Type() == targetType {
		return candidate
	}
	// Smooth int <-> float transitions common with JSON/real-time sources.
	switch targetType {
	case ua.TypeDouble:
		switch n := candidate.Value().(type) {
		case int64:
			return ua.NewVariant(float64(n))
		case int32:
			return ua.NewVariant(float64(n))
		case float32:
			return ua.NewVariant(float64(n))
		case uint64:
			return ua.NewVariant(float64(n))
		}
	case ua.TypeInt64:
		switch n := candidate.Value().(type) {
		case float64:
			return ua.NewVariant(int64(n))
		case int32:
			return ua.NewVariant(int64(n))
		}
	case ua.TypeString:
		return ua.NewVariant(fmt.Sprint(candidate.Value()))
	}
	return candidate
}

func preparePKIDir(pkiDir string, cfg opcuaConfig) error {
	dirs := []string{
		filepath.Join(pkiDir, "own", "certs"),
		filepath.Join(pkiDir, "own", "private"),
		filepath.Join(pkiDir, "trusted", "certs"),
		filepath.Join(pkiDir, "issuer", "certs"),
		filepath.Join(pkiDir, "rejected", "certs"),
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	if strings.TrimSpace(cfg.ServerCert) != "" && strings.TrimSpace(cfg.ServerKey) != "" {
		certDER, err := parseCertDER(cfg.ServerCert)
		if err != nil {
			return err
		}
		keyBytes, err := decodePEM(cfg.ServerKey)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(pkiDir, "own", "certs", "server.der"), certDER, 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(pkiDir, "own", "private", "server.pem"), keyBytes, 0o600); err != nil {
			return err
		}
	}
	if strings.TrimSpace(cfg.TrustedCA) != "" {
		der, err := parseCertDER(cfg.TrustedCA)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(pkiDir, "issuer", "certs", "ca.der"), der, 0o644); err != nil {
			return err
		}
	}
	if strings.TrimSpace(cfg.TrustedClientCert) != "" {
		der, err := parseCertDER(cfg.TrustedClientCert)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(pkiDir, "trusted", "certs", "client.der"), der, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func parseUsersParam(raw any, dst map[string]string) error {
	var rawBytes []byte
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" || trimmed == "[]" {
			return nil
		}
		rawBytes = []byte(trimmed)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		rawBytes = b
	}
	var list []userCredential
	if err := json.Unmarshal(rawBytes, &list); err != nil {
		return err
	}
	for _, u := range list {
		name := strings.TrimSpace(u.Username)
		if name == "" {
			return errors.New("username cannot be empty")
		}
		dst[name] = u.Password
	}
	return nil
}

func decodePEM(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.Contains(trimmed, "-----BEGIN") {
		return []byte(trimmed), nil
	}
	return base64.StdEncoding.DecodeString(trimmed)
}

func parseCertDER(raw string) ([]byte, error) {
	b, err := decodePEM(raw)
	if err != nil {
		return nil, err
	}
	if block, _ := pem.Decode(b); block != nil {
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return nil, err
		}
		return block.Bytes, nil
	}
	if _, err := x509.ParseCertificate(b); err != nil {
		return nil, errors.New("certificate is neither valid PEM nor DER x509")
	}
	return b, nil
}

func subKey(source, group string) string {
	return source + "\x00" + group
}

func sanitizePathSegment(s string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", "..", "_", " ", "_")
	out := strings.TrimSpace(r.Replace(s))
	if out == "" {
		return "default"
	}
	return out
}
