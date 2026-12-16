package northbound

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// --- Clone App & Global Apps Export / Import ---

// CopyNode clones an existing northbound application (plugin, settings, log level, and all
// subscriptions) to targetName. The cloned app is left in RunningStateReady (not auto-started)
// so callers can adjust ports or client IDs without causing conflicts.
func (e *Engine) CopyNode(sourceName, targetName string) (NodeInfo, error) {
	sourceName = strings.TrimSpace(sourceName)
	targetName = strings.TrimSpace(targetName)
	if sourceName == "" || targetName == "" {
		return NodeInfo{}, fmt.Errorf("%w: source and target node names are required", ErrInvalidArgument)
	}

	e.mu.Lock()
	src, ok := e.nodes[sourceName]
	if !ok {
		e.mu.Unlock()
		return NodeInfo{}, ErrNodeNotFound
	}
	if src.plugin.Meta().Single {
		e.mu.Unlock()
		return NodeInfo{}, ErrNodeNotAllowModify
	}
	if _, exists := e.nodes[targetName]; exists {
		e.mu.Unlock()
		return NodeInfo{}, ErrNodeExists
	}

	dst := e.newAppRuntime(targetName, src.plugin)
	dst.logLevel = src.logLevel
	if src.configured {
		clonedParams := cloneAnyMap(src.params)
		if err := dst.instance.ApplyConfig(cloneAnyMap(clonedParams)); err != nil {
			e.mu.Unlock()
			return NodeInfo{}, fmt.Errorf("apply cloned config: %w", err)
		}
		dst.params = clonedParams
		dst.configured = true
		dst.running = RunningStateReady
	}

	e.nodes[targetName] = dst
	e.subscriptions[targetName] = make(map[routeKey]Subscription, len(e.subscriptions[sourceName]))
	for rk, sub := range e.subscriptions[sourceName] {
		cp := sub
		cp.App = targetName
		if sub.Params != nil {
			pCopy := *sub.Params
			if sub.Params.StaticTags != nil {
				pCopy.StaticTags = cloneAnyMap(sub.Params.StaticTags)
			}
			cp.Params = &pCopy
		}
		e.subscriptions[targetName][rk] = cp
		if e.routes[rk] == nil {
			e.routes[rk] = make(map[string]Subscription)
		}
		e.routes[rk][targetName] = cp
	}

	if err := e.persistLocked(); err != nil {
		e.mu.Unlock()
		return NodeInfo{}, err
	}
	info := e.nodeInfoLocked(dst)
	e.mu.Unlock()

	e.emitAuditEvent("/node/add", map[string]any{"name": targetName, "plugin": info.Plugin})
	return info, nil
}

// ExportApps exports all northbound applications, their settings, and their subscriptions
// into a portable JSON bundle compatible with /api/v2/global/apps.
// When redactSecrets is true, password/key/token/users fields are masked as "[REDACTED]".
func (e *Engine) ExportApps(redactSecrets bool) ExportAppsBundle {
	e.mu.RLock()
	defer e.mu.RUnlock()

	apps := make([]ExportedApp, 0, len(e.nodes))
	for _, rt := range e.nodes {
		params := cloneAnyMap(rt.params)
		if redactSecrets && len(params) > 0 {
			params = RedactSecretParams(params)
		}
		subs := e.snapshotSubscriptionsLocked(rt.name)
		apps = append(apps, ExportedApp{
			Name:          rt.name,
			Plugin:        rt.pluginName,
			Configured:    rt.configured,
			Running:       rt.running == RunningStateRunning,
			LogLevel:      rt.logLevel,
			Params:        params,
			Subscriptions: subs,
		})
	}
	sort.Slice(apps, func(i, j int) bool { return apps[i].Name < apps[j].Name })
	return ExportAppsBundle{
		Version:    "1.0",
		ExportedAt: time.Now().UTC().Format(time.RFC3339),
		Apps:       apps,
	}
}

// ImportApps imports northbound applications, settings, and subscriptions from an ExportAppsBundle.
// When replace is true, non-singleton apps not present in bundle are removed first.
// Any start errors (e.g. busy port) are collected in result.Warnings while preserving imported configs.
func (e *Engine) ImportApps(bundle ExportAppsBundle, replace bool) (ImportAppsResult, error) {
	if len(bundle.Apps) == 0 && !replace {
		return ImportAppsResult{}, fmt.Errorf("%w: apps list is empty", ErrInvalidArgument)
	}

	// Validate plugin existence upfront before mutating engine state.
	e.mu.RLock()
	for _, app := range bundle.Apps {
		name := strings.TrimSpace(app.Name)
		plugin := strings.TrimSpace(app.Plugin)
		if name == "" || plugin == "" {
			e.mu.RUnlock()
			return ImportAppsResult{}, fmt.Errorf("%w: each app requires non-empty name and plugin", ErrInvalidArgument)
		}
		if _, ok := e.plugins[plugin]; !ok {
			e.mu.RUnlock()
			return ImportAppsResult{}, fmt.Errorf("%w: %s", ErrPluginNotFound, plugin)
		}
	}
	existing := make(map[string]bool, len(e.nodes))
	singletons := make(map[string]bool)
	for name, rt := range e.nodes {
		existing[name] = true
		if rt.plugin.Meta().Single {
			singletons[name] = true
		}
	}
	e.mu.RUnlock()

	if replace {
		keep := make(map[string]bool, len(bundle.Apps))
		for _, a := range bundle.Apps {
			keep[strings.TrimSpace(a.Name)] = true
		}
		for name := range existing {
			if singletons[name] || keep[name] {
				continue
			}
			_ = e.DeleteNode(name)
			delete(existing, name)
		}
	}

	var res ImportAppsResult
	for _, app := range bundle.Apps {
		name := strings.TrimSpace(app.Name)
		plugin := strings.TrimSpace(app.Plugin)

		if !existing[name] {
			if _, err := e.CreateNode(name, plugin); err != nil {
				return res, fmt.Errorf("create app %q: %w", name, err)
			}
			res.Created++
			existing[name] = true
		} else {
			res.Updated++
		}

		if app.LogLevel != "" {
			_ = e.SetNodeLogLevel(name, app.LogLevel)
		}

		if app.Configured && len(app.Params) > 0 {
			// Skip masked placeholder secrets when merging onto an existing configured app.
			params := cloneAnyMap(app.Params)
			if curParams, ok, _ := e.GetNodeSetting(name); ok && len(curParams) > 0 {
				for k, v := range params {
					if s, isStr := v.(string); isStr && s == "[REDACTED]" {
						if prev, exists := curParams[k]; exists {
							params[k] = prev
						}
					}
				}
			}
			if err := e.SetNodeSetting(name, params); err != nil {
				if errors.Is(err, ErrStartFailed) {
					res.Warnings = append(res.Warnings, fmt.Sprintf("%s: %v", name, err))
				} else {
					res.Warnings = append(res.Warnings, fmt.Sprintf("%s config skipped: %v", name, err))
				}
			}
			if !app.Running {
				_, _ = e.ControlNode(name, false)
			}
		}

		if len(app.Subscriptions) > 0 {
			_ = e.ClearSubscriptions(name)
			if err := e.BatchAddSubscriptions(name, app.Subscriptions); err != nil {
				res.Warnings = append(res.Warnings, fmt.Sprintf("%s subscriptions: %v", name, err))
			}
		}
	}
	return res, nil
}

// --- OpenTelemetry Config API ---

// GetOTelConfig returns the current OpenTelemetry tracing configuration.
func (e *Engine) GetOTelConfig() OTelConfig {
	if e.otel == nil {
		return OTelConfig{Action: "stop"}
	}
	return e.otel.config()
}

// SetOTelConfig applies and starts/stops the built-in zero-dependency OTLP/HTTP JSON tracer.
func (e *Engine) SetOTelConfig(cfg OTelConfig) error {
	if e.otel == nil {
		e.otel = newOTelManager(nil)
	}
	return e.otel.applyConfig(cfg)
}

// --- OPC UA / PKI Certificate Management Wrappers ---

func (e *Engine) certManager(appName string) (CertManager, error) {
	e.mu.RLock()
	rt, ok := e.nodes[strings.TrimSpace(appName)]
	e.mu.RUnlock()
	if !ok {
		return nil, ErrNodeNotFound
	}
	cm, ok := rt.instance.(CertManager)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrCertNotSupported, rt.pluginName)
	}
	return cm, nil
}

func (e *Engine) SelfSignServerCert(appName string, daysValid int) (ServerCertInfo, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return ServerCertInfo{}, err
	}
	return cm.SelfSignServerCert(daysValid)
}

func (e *Engine) UploadServerCert(appName, certRaw, keyRaw string) (ServerCertInfo, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return ServerCertInfo{}, err
	}
	return cm.UploadServerCert(certRaw, keyRaw)
}

func (e *Engine) GetServerCert(appName string) (ServerCertInfo, bool, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return ServerCertInfo{}, false, err
	}
	return cm.GetServerCert()
}

func (e *Engine) ExportServerCert(appName string) ([]byte, string, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return nil, "", err
	}
	return cm.ExportServerCertDER()
}

func (e *Engine) ListClientCerts(appName string) ([]ClientCertInfo, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return nil, err
	}
	return cm.ListClientCerts()
}

func (e *Engine) UploadClientCert(appName, certRaw string) (ClientCertInfo, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return ClientCertInfo{}, err
	}
	return cm.UploadClientCert(certRaw)
}

func (e *Engine) TrustClientCert(appName, fingerprint string) (ClientCertInfo, error) {
	cm, err := e.certManager(appName)
	if err != nil {
		return ClientCertInfo{}, err
	}
	return cm.TrustClientCert(fingerprint)
}

func (e *Engine) DeleteClientCert(appName, fingerprint string) error {
	cm, err := e.certManager(appName)
	if err != nil {
		return err
	}
	return cm.DeleteClientCert(fingerprint)
}
