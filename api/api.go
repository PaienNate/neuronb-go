package api

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humagin"
	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
)

// NewConfig returns the default Huma OpenAPI 3.1 configuration for northbound-kit.
func NewConfig(title, version string) huma.Config {
	if title == "" {
		title = "Northbound Kit API"
	}
	if version == "" {
		version = "1.0.0"
	}
	cfg := huma.DefaultConfig(title, version)
	cfg.Info.Description = "Neuron-compatible Northbound management & distribution API"
	return cfg
}

type mountOptions struct {
	authMiddleware  []gin.HandlerFunc
	writeMiddleware []gin.HandlerFunc
	disableWriteAPI bool
}

// MountOption customizes API routing, host authentication middleware, and write-API guards.
type MountOption func(*mountOptions)

// WithAuthMiddleware attaches host authentication/authorization Gin middleware
// (e.g. a host platform's JWTAuth or session middleware) to all mounted northbound
// API routes (/api/v1/* and /api/v2/*). Static UI files served by webui.MountGin
// remain accessible so the SPA can bootstrap and attach host tokens.
func WithAuthMiddleware(mw ...gin.HandlerFunc) MountOption {
	return func(o *mountOptions) {
		for _, h := range mw {
			if h != nil {
				o.authMiddleware = append(o.authMiddleware, h)
			}
		}
	}
}

// WithWriteMiddleware attaches additional host Gin middleware (such as RBAC, device-control
// authorization, or audit logging) specifically to the HTTP device-write endpoints
// (/api/v2/write, /api/v2/write/tags, /api/v2/write/gtags).
func WithWriteMiddleware(mw ...gin.HandlerFunc) MountOption {
	return func(o *mountOptions) {
		for _, h := range mw {
			if h != nil {
				o.writeMiddleware = append(o.writeMiddleware, h)
			}
		}
	}
}

// WithDisableWriteAPI disables registering /api/v2/write* HTTP endpoints altogether
// (read-only HTTP mode when device writes must only go through other channels).
func WithDisableWriteAPI(disable bool) MountOption {
	return func(o *mountOptions) {
		o.disableWriteAPI = disable
	}
}

func onlyForPathPrefix(fullPrefix string, mw gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, fullPrefix) {
			mw(c)
			return
		}
		c.Next()
	}
}

// MountGin registers all Northbound Huma routes on a Gin engine (optionally under a prefix group).
// Pass prefix "" for root mounting, or e.g. "/northbound" to mount under a sub-path.
// Optional MountOptions attach host auth/RBAC middleware cleanly onto the mounted Gin group.
func MountGin(r *gin.Engine, prefix string, engine *nb.Engine, opts ...MountOption) huma.API {
	var mo mountOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&mo)
		}
	}
	cleanPrefix := strings.TrimRight(prefix, "/")
	cfg := NewConfig("Northbound Kit API", "1.0.0")

	var hAPI huma.API
	if cleanPrefix == "" && len(mo.authMiddleware) == 0 && len(mo.writeMiddleware) == 0 {
		hAPI = humagin.New(r, cfg)
	} else {
		grp := r.Group(cleanPrefix)
		if len(mo.authMiddleware) > 0 {
			grp.Use(mo.authMiddleware...)
		}
		if len(mo.writeMiddleware) > 0 {
			writePrefix := cleanPrefix + "/api/v2/write"
			for _, mw := range mo.writeMiddleware {
				grp.Use(onlyForPathPrefix(writePrefix, mw))
			}
		}
		hAPI = humagin.NewWithGroup(r, grp, cfg)
	}
	registerHumaWithOptions(hAPI, engine, mo)
	return hAPI
}

// RegisterHuma registers all northbound management and HTTP read/write operations on any Huma API adapter
// (Gin, Chi, net/http, Echo, Fiber, etc.).
func RegisterHuma(hAPI huma.API, engine *nb.Engine) {
	registerHumaWithOptions(hAPI, engine, mountOptions{})
}

func registerHumaWithOptions(hAPI huma.API, engine *nb.Engine, mo mountOptions) {
	// --- Plugins & Schemas ---
	huma.Register(hAPI, huma.Operation{
		OperationID: "listPlugins",
		Method:      http.MethodGet,
		Path:        "/api/v1/plugins",
		Summary:     "List registered northbound plugins",
		Tags:        []string{"Plugins"},
	}, func(_ context.Context, _ *struct{}) (*PluginsResponse, error) {
		resp := &PluginsResponse{}
		resp.Body.Plugins = engine.ListPlugins()
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "getPluginSchema",
		Method:      http.MethodGet,
		Path:        "/api/v1/schemas/{name}",
		Summary:     "Get ordered JSON schema for a northbound plugin",
		Tags:        []string{"Plugins"},
	}, func(_ context.Context, in *SchemaInput) (*SchemaResponse, error) {
		fields, err := engine.GetPluginSchema(in.Name)
		if err != nil {
			return nil, mapError(err)
		}
		resp := &SchemaResponse{}
		resp.Body.SchemaName = in.Name
		resp.Body.Fields = fields
		return resp, nil
	})

	// --- Upstream Sources (Catalog for Subscription Dropdowns) ---
	huma.Register(hAPI, huma.Operation{
		OperationID: "listSources",
		Method:      http.MethodGet,
		Path:        "/api/v1/sources",
		Summary:     "List registered upstream real-time sources and groups",
		Tags:        []string{"Sources"},
	}, func(_ context.Context, _ *struct{}) (*SourcesResponse, error) {
		resp := &SourcesResponse{}
		resp.Body.Sources = engine.ListSources()
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "listSourceGroups",
		Method:      http.MethodGet,
		Path:        "/api/v1/sources/{source}/groups",
		Summary:     "List available groups for a given upstream source",
		Tags:        []string{"Sources"},
	}, func(_ context.Context, in *SourceGroupsInput) (*SourceGroupsResponse, error) {
		resp := &SourceGroupsResponse{}
		resp.Body.Source = in.Source
		resp.Body.Groups = engine.ListSourceGroups(in.Source)
		return resp, nil
	})

	// --- Northbound Applications ---
	huma.Register(hAPI, huma.Operation{
		OperationID: "listApps",
		Method:      http.MethodGet,
		Path:        "/api/v1/apps",
		Summary:     "List all northbound application nodes",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, _ *struct{}) (*AppsResponse, error) {
		resp := &AppsResponse{}
		resp.Body.Nodes = engine.ListNodes()
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "createApp",
		Method:      http.MethodPost,
		Path:        "/api/v1/apps",
		Summary:     "Create a new northbound application node",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *CreateAppInput) (*AppResponse, error) {
		info, err := engine.CreateNode(in.Body.Name, in.Body.Plugin)
		if err != nil {
			return nil, mapError(err)
		}
		return &AppResponse{Body: info}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "listAppStates",
		Method:      http.MethodGet,
		Path:        "/api/v1/apps/states",
		Summary:     "Get live running and link state for all northbound apps",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, _ *struct{}) (*AppStatesResponse, error) {
		resp := &AppStatesResponse{}
		resp.Body.States = engine.GetNodeStates()
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "renameApp",
		Method:      http.MethodPut,
		Path:        "/api/v1/apps/{name}",
		Summary:     "Rename a northbound application node",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *RenameAppInput) (*AppResponse, error) {
		info, err := engine.RenameNode(in.Name, in.Body.NewName)
		if err != nil {
			return nil, mapError(err)
		}
		return &AppResponse{Body: info}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "deleteApp",
		Method:      http.MethodDelete,
		Path:        "/api/v1/apps/{name}",
		Summary:     "Delete a northbound application node",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *AppNameInput) (*EmptyResponse, error) {
		if err := engine.DeleteNode(in.Name); err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "controlApp",
		Method:      http.MethodPost,
		Path:        "/api/v1/apps/{name}/control",
		Summary:     "Start or stop a northbound application node",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *ControlAppInput) (*ControlAppResponse, error) {
		st, err := engine.ControlNode(in.Name, in.Body.Cmd == "start")
		if err != nil {
			return nil, mapError(err)
		}
		return &ControlAppResponse{Body: st}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "getAppSetting",
		Method:      http.MethodGet,
		Path:        "/api/v1/apps/{name}/setting",
		Summary:     "Get current configuration parameters of a northbound app",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *AppNameInput) (*AppSettingResponse, error) {
		params, configured, err := engine.GetNodeSetting(in.Name)
		if err != nil {
			return nil, mapError(err)
		}
		resp := &AppSettingResponse{}
		resp.Body.Node = in.Name
		resp.Body.Configured = configured
		resp.Body.Params = params
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "saveAppSetting",
		Method:      http.MethodPut,
		Path:        "/api/v1/apps/{name}/setting",
		Summary:     "Save and apply configuration parameters for a northbound app",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *SaveAppSettingInput) (*SaveAppSettingResponse, error) {
		resp := &SaveAppSettingResponse{}
		err := engine.SetNodeSetting(in.Name, in.Body.Params)
		if err != nil {
			if errors.Is(err, nb.ErrStartFailed) {
				resp.Body.Saved = true
				resp.Body.Running = nb.RunningStateReady
				resp.Body.Warning = err.Error()
				return resp, nil
			}
			return nil, mapError(err)
		}
		resp.Body.Saved = true
		if st, stErr := engine.GetNodeState(in.Name); stErr == nil {
			resp.Body.Running = st.Running
		}
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "updateAppLogLevel",
		Method:      http.MethodPut,
		Path:        "/api/v1/apps/{name}/log-level",
		Summary:     "Update log level for a northbound app",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *LogLevelInput) (*EmptyResponse, error) {
		if err := engine.SetNodeLogLevel(in.Name, in.Body.Level); err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "getAppMetrics",
		Method:      http.MethodGet,
		Path:        "/api/v1/apps/{name}/metrics",
		Summary:     "Get live statistics metrics and recent outgoing payloads for a northbound app",
		Tags:        []string{"Apps"},
	}, func(_ context.Context, in *AppNameInput) (*AppMetricsResponse, error) {
		metrics, err := engine.GetNodeMetrics(in.Name)
		if err != nil {
			return nil, mapError(err)
		}
		history, _ := engine.GetNodeMetricsHistory(in.Name)
		recent, _ := engine.GetNodeRecentMessages(in.Name)
		resp := &AppMetricsResponse{}
		resp.Body.Node = in.Name
		resp.Body.Metrics = metrics
		resp.Body.History = history
		resp.Body.RecentMessages = recent
		return resp, nil
	})

	// --- Subscriptions ---
	huma.Register(hAPI, huma.Operation{
		OperationID: "listSubscriptions",
		Method:      http.MethodGet,
		Path:        "/api/v1/apps/{name}/subscriptions",
		Summary:     "List subscribed upstream source/groups for a northbound app",
		Tags:        []string{"Subscriptions"},
	}, func(_ context.Context, in *AppNameInput) (*SubscriptionsResponse, error) {
		subs, err := engine.ListSubscriptions(in.Name)
		if err != nil {
			return nil, mapError(err)
		}
		resp := &SubscriptionsResponse{}
		resp.Body.Groups = subs
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "addSubscription",
		Method:      http.MethodPost,
		Path:        "/api/v1/apps/{name}/subscriptions",
		Summary:     "Subscribe a northbound app to an upstream source/group",
		Tags:        []string{"Subscriptions"},
	}, func(_ context.Context, in *SubscriptionInput) (*EmptyResponse, error) {
		err := engine.AddSubscription(nb.Subscription{
			App:    in.Name,
			Source: in.Body.Source,
			Group:  in.Body.Group,
			Params: in.Body.Params,
		})
		if err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "batchAddSubscriptions",
		Method:      http.MethodPost,
		Path:        "/api/v1/apps/{name}/subscriptions/batch",
		Summary:     "Batch subscribe a northbound app to multiple upstream source/groups",
		Tags:        []string{"Subscriptions"},
	}, func(_ context.Context, in *BatchSubscriptionsInput) (*EmptyResponse, error) {
		subs := make([]nb.Subscription, 0, len(in.Body.Groups))
		for _, g := range in.Body.Groups {
			subs = append(subs, nb.Subscription{
				App:    in.Name,
				Source: g.Source,
				Group:  g.Group,
				Params: g.Params,
			})
		}
		if err := engine.BatchAddSubscriptions(in.Name, subs); err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "updateSubscription",
		Method:      http.MethodPut,
		Path:        "/api/v1/apps/{name}/subscriptions",
		Summary:     "Update subscription parameters (e.g. MQTT topic)",
		Tags:        []string{"Subscriptions"},
	}, func(_ context.Context, in *SubscriptionInput) (*EmptyResponse, error) {
		err := engine.UpdateSubscription(nb.Subscription{
			App:    in.Name,
			Source: in.Body.Source,
			Group:  in.Body.Group,
			Params: in.Body.Params,
		})
		if err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "deleteSubscription",
		Method:      http.MethodDelete,
		Path:        "/api/v1/apps/{name}/subscriptions",
		Summary:     "Unsubscribe a northbound app from an upstream source/group",
		Tags:        []string{"Subscriptions"},
	}, func(_ context.Context, in *DeleteSubscriptionInput) (*EmptyResponse, error) {
		if err := engine.DeleteSubscription(in.Name, in.Source, in.Group); err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "clearSubscriptions",
		Method:      http.MethodDelete,
		Path:        "/api/v1/apps/{name}/subscriptions/all",
		Summary:     "Clear all subscriptions for a northbound app",
		Tags:        []string{"Subscriptions"},
	}, func(_ context.Context, in *AppNameInput) (*EmptyResponse, error) {
		if err := engine.ClearSubscriptions(in.Name); err != nil {
			return nil, mapError(err)
		}
		return &EmptyResponse{}, nil
	})

	// --- Neuron-compatible HTTP Read / Write Tag APIs (/api/v2/read*, /api/v2/write*) ---
	huma.Register(hAPI, huma.Operation{
		OperationID: "readTags",
		Method:      http.MethodPost,
		Path:        "/api/v2/read",
		Summary:     "Read latest tag values for an upstream source/group (Neuron HTTP API compatible)",
		Tags:        []string{"Read / Write"},
	}, func(_ context.Context, in *ReadTagsInput) (*ReadTagsResponse, error) {
		frame, ok := engine.ReadLatest(in.Body.Node, in.Body.Group)
		if !ok {
			return nil, huma.Error404NotFound("no latest data available for source/group")
		}
		tags := collectReadTags(frame, in.Body.Name, in.Body.Desc, in.Body.Tags, false)
		resp := &ReadTagsResponse{}
		resp.Body.Tags = tags
		return resp, nil
	})

	huma.Register(hAPI, huma.Operation{
		OperationID: "readTagsPaginate",
		Method:      http.MethodPost,
		Path:        "/api/v2/read/paginate",
		Summary:     "Read latest tag values with pagination and filters (Neuron HTTP API compatible)",
		Tags:        []string{"Read / Write"},
	}, func(_ context.Context, in *ReadTagsPaginateInput) (*ReadTagsPaginateResponse, error) {
		frame, ok := engine.ReadLatest(in.Body.Node, in.Body.Group)
		if !ok {
			return nil, huma.Error404NotFound("no latest data available for source/group")
		}
		all := collectReadTags(frame, in.Body.Name, in.Body.Desc, nil, in.Body.IsError)
		page := in.Body.CurrentPage
		if page < 1 {
			page = 1
		}
		pageSize := in.Body.PageSize
		if pageSize < 1 {
			pageSize = 50
		}
		start := (page - 1) * pageSize
		var paged []ReadTagItem
		if start < len(all) {
			end := start + pageSize
			if end > len(all) {
				end = len(all)
			}
			paged = all[start:end]
		} else {
			paged = []ReadTagItem{}
		}
		resp := &ReadTagsPaginateResponse{}
		resp.Body.Meta = ReadPaginateMeta{
			CurrentPage: page,
			PageSize:    pageSize,
			Total:       len(all),
		}
		resp.Body.Tags = paged
		return resp, nil
	})

	if !mo.disableWriteAPI {
		huma.Register(hAPI, huma.Operation{
			OperationID: "writeTag",
			Method:      http.MethodPost,
			Path:        "/api/v2/write",
			Summary:     "Write a single tag value to an upstream source (Neuron HTTP API compatible)",
			Tags:        []string{"Read / Write"},
		}, func(_ context.Context, in *WriteTagInput) (*WriteTagResponse, error) {
			if err := engine.WriteTag(nb.WriteRequest{
				App:    "http-api",
				Source: in.Body.Node,
				Group:  in.Body.Group,
				Tag:    in.Body.Tag,
				Value:  in.Body.Value,
			}); err != nil {
				return nil, mapError(err)
			}
			resp := &WriteTagResponse{}
			resp.Body.Error = 0
			return resp, nil
		})

		huma.Register(hAPI, huma.Operation{
			OperationID: "writeTags",
			Method:      http.MethodPost,
			Path:        "/api/v2/write/tags",
			Summary:     "Batch write multiple tags in the same group (Neuron HTTP API compatible)",
			Tags:        []string{"Read / Write"},
		}, func(_ context.Context, in *WriteTagsInput) (*WriteTagsResponse, error) {
			results := make([]WriteTagResultItem, 0, len(in.Body.Tags))
			overallErr := 0
			for _, item := range in.Body.Tags {
				err := engine.WriteTag(nb.WriteRequest{
					App:    "http-api",
					Source: in.Body.Node,
					Group:  in.Body.Group,
					Tag:    item.Tag,
					Value:  item.Value,
				})
				res := WriteTagResultItem{Tag: item.Tag}
				if err != nil {
					res.Error = mapWriteErrorCode(err)
					res.Message = err.Error()
					if overallErr == 0 {
						overallErr = res.Error
					}
				}
				results = append(results, res)
			}
			resp := &WriteTagsResponse{}
			resp.Body.Error = overallErr
			resp.Body.Tags = results
			return resp, nil
		})

		huma.Register(hAPI, huma.Operation{
			OperationID: "writeGroupTags",
			Method:      http.MethodPost,
			Path:        "/api/v2/write/gtags",
			Summary:     "Batch write tags across multiple groups of a source (Neuron HTTP API compatible)",
			Tags:        []string{"Read / Write"},
		}, func(_ context.Context, in *WriteGroupTagsInput) (*WriteGroupTagsResponse, error) {
			var results []WriteTagResultItem
			overallErr := 0
			for _, grp := range in.Body.Groups {
				for _, item := range grp.Tags {
					err := engine.WriteTag(nb.WriteRequest{
						App:    "http-api",
						Source: in.Body.Node,
						Group:  grp.Group,
						Tag:    item.Tag,
						Value:  item.Value,
					})
					res := WriteTagResultItem{Group: grp.Group, Tag: item.Tag}
					if err != nil {
						res.Error = mapWriteErrorCode(err)
						res.Message = err.Error()
						if overallErr == 0 {
							overallErr = res.Error
						}
					}
					results = append(results, res)
				}
			}
			resp := &WriteGroupTagsResponse{}
			resp.Body.Error = overallErr
			resp.Body.Results = results
			return resp, nil
		})
	}
}

func collectReadTags(frame nb.DataFrame, nameFilter, descFilter string, whitelist []string, onlyErrors bool) []ReadTagItem {
	var allow map[string]struct{}
	if len(whitelist) > 0 {
		allow = make(map[string]struct{}, len(whitelist))
		for _, w := range whitelist {
			allow[w] = struct{}{}
		}
	}
	nameFilter = strings.ToLower(strings.TrimSpace(nameFilter))
	descFilter = strings.ToLower(strings.TrimSpace(descFilter))

	matches := func(tag string) bool {
		if allow != nil {
			if _, ok := allow[tag]; !ok {
				return false
			}
		}
		if nameFilter != "" && !strings.Contains(strings.ToLower(tag), nameFilter) {
			return false
		}
		if descFilter != "" {
			var desc string
			if frame.Metas != nil && frame.Metas[tag] != nil {
				for k, v := range frame.Metas[tag] {
					if strings.EqualFold(k, "description") || strings.EqualFold(k, "desc") {
						if s, ok := v.(string); ok {
							desc = s
							break
						}
					}
				}
			}
			if !strings.Contains(strings.ToLower(desc), descFilter) {
				return false
			}
		}
		return true
	}

	keys := make([]string, 0, len(frame.Values)+len(frame.Errors))
	seen := make(map[string]struct{}, len(frame.Values)+len(frame.Errors))
	if !onlyErrors {
		for k := range frame.Values {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	for k := range frame.Errors {
		if _, exists := seen[k]; !exists {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	out := make([]ReadTagItem, 0, len(keys))
	for _, k := range keys {
		if !matches(k) {
			continue
		}
		item := ReadTagItem{Name: k}
		if frame.Metas != nil && len(frame.Metas[k]) > 0 {
			item.Metas = frame.Metas[k]
		}
		if code, isErr := frame.Errors[k]; isErr && (onlyErrors || frame.Values[k] == nil) {
			item.Error = code
		} else {
			item.Value = frame.Values[k]
		}
		out = append(out, item)
	}
	return out
}

func mapWriteErrorCode(err error) int {
	return nb.WriteErrorCode(err)
}

func mapError(err error) error {
	switch {
	case errors.Is(err, nb.ErrNodeNotFound),
		errors.Is(err, nb.ErrPluginNotFound),
		errors.Is(err, nb.ErrSubscriptionNotFound):
		return huma.Error404NotFound(err.Error())
	case errors.Is(err, nb.ErrNodeExists),
		errors.Is(err, nb.ErrSubscriptionExists):
		return huma.Error409Conflict(err.Error())
	case errors.Is(err, nb.ErrTagNotWritable):
		return huma.Error403Forbidden(err.Error())
	case errors.Is(err, nb.ErrWriteNotSupported):
		return huma.Error501NotImplemented(err.Error())
	case errors.Is(err, nb.ErrNodeNotConfigured),
		errors.Is(err, nb.ErrInvalidArgument),
		errors.Is(err, nb.ErrNodeNotAllowModify):
		return huma.Error400BadRequest(err.Error())
	default:
		return huma.Error422UnprocessableEntity(err.Error())
	}
}
