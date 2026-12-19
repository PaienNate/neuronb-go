package neuroncompat

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
)

type neuronNode struct {
	Plugin            string `json:"plugin"`
	Name              string `json:"name"`
	SupportImportTags bool   `json:"support_import_tags"`
	Tags              string `json:"tags"`
}

type neuronGroup struct {
	TagCount int    `json:"tag_count"`
	Name     string `json:"name"`
	Interval int    `json:"interval"`
}

type neuronTag struct {
	Type         int     `json:"type"`
	Name         string  `json:"name"`
	Attribute    int     `json:"attribute"`
	Precision    int     `json:"precision"`
	Decimal      float64 `json:"decimal"`
	Bias         float64 `json:"bias"`
	Address      string  `json:"address"`
	Description  string  `json:"description"`
	Unit         string  `json:"unit"`
	ResolvedType int     `json:"resolved_type"`
}

type neuronSubscribeGroup struct {
	Driver     string         `json:"driver"`
	Group      string         `json:"group"`
	Params     map[string]any `json:"params,omitempty"`
	StaticTags map[string]any `json:"static_tags,omitempty"`
}

type neuronSubscribeInput struct {
	App        string         `json:"app"`
	Driver     string         `json:"driver"`
	Group      string         `json:"group"`
	Params     map[string]any `json:"params,omitempty"`
	StaticTags map[string]any `json:"static_tags,omitempty"`
}

type neuronSubscribesInput struct {
	App    string                 `json:"app"`
	Groups []neuronSubscribeGroup `json:"groups"`
}

type neuronNodeState struct {
	Node     string `json:"node"`
	Running  int    `json:"running"`
	Link     int    `json:"link"`
	RTT      int    `json:"rtt"`
	LogLevel string `json:"log_level"`
}

func (g *Gateway) handleNodeList(c *gin.Context) {
	typ := strings.TrimSpace(c.Query("type"))
	if typ == "" {
		writeGatewayError(c, http.StatusBadRequest, 1002, "type is required")
		return
	}
	nodeFilter := strings.TrimSpace(c.Query("node"))
	pluginFilter := strings.TrimSpace(c.Query("plugin"))

	nodes := make([]neuronNode, 0)
	switch typ {
	case "1":
		for _, src := range g.engine.ListSources() {
			if nodeFilter != "" && src.Name != nodeFilter {
				continue
			}
			plugin := g.sourcePlugin(src)
			if !matchesPluginFilter(plugin, pluginFilter) {
				continue
			}
			nodes = append(nodes, neuronNode{
				Plugin:            plugin,
				Name:              src.Name,
				SupportImportTags: false,
				Tags:              "",
			})
		}
	case "2":
		for _, node := range g.engine.ListNodes() {
			if nodeFilter != "" && node.Name != nodeFilter {
				continue
			}
			if !matchesPluginFilter(node.Plugin, pluginFilter) {
				continue
			}
			nodes = append(nodes, neuronNode{
				Plugin:            node.Plugin,
				Name:              node.Name,
				SupportImportTags: false,
				Tags:              "",
			})
		}
	default:
		writeGatewayError(c, http.StatusBadRequest, 1002, "invalid node type")
		return
	}
	c.JSON(http.StatusOK, gin.H{"nodes": nodes})
}

func matchesPluginFilter(plugin, filter string) bool {
	if filter == "" {
		return true
	}
	for _, want := range strings.Split(filter, ",") {
		if strings.EqualFold(strings.TrimSpace(want), plugin) {
			return true
		}
	}
	return false
}

func (g *Gateway) sourcePlugin(src nb.SourceMeta) string {
	if p := strings.TrimSpace(src.Plugin); p != "" {
		return p
	}
	for _, key := range []string{"plugin", "protocol", "driver"} {
		if v, ok := src.Properties[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return g.st.defaultProtocol
}

func (g *Gateway) handleGroupList(c *gin.Context) {
	node := strings.TrimSpace(c.Query("node"))
	if node == "" {
		writeGatewayError(c, http.StatusBadRequest, 1002, "node is required")
		return
	}
	src, ok := findSource(g.engine, node)
	if !ok {
		writeGatewayError(c, http.StatusNotFound, 2003, "node does not exist")
		return
	}
	groups := make([]neuronGroup, 0, len(src.Groups))
	for _, group := range src.Groups {
		interval := g.st.groupInterval
		if v, ok := g.engine.GetGroupInterval(node, group); ok && v > 0 {
			interval = v
		}
		tagCount := len(g.engine.ListTagMeta(node, group))
		groups = append(groups, neuronGroup{TagCount: tagCount, Name: group, Interval: interval})
	}
	c.JSON(http.StatusOK, gin.H{"groups": groups})
}

func (g *Gateway) handleTagList(c *gin.Context) {
	node := strings.TrimSpace(c.Query("node"))
	group := strings.TrimSpace(c.Query("group"))
	if node == "" || group == "" {
		writeGatewayError(c, http.StatusBadRequest, 1002, "node and group are required")
		return
	}
	src, ok := findSource(g.engine, node)
	if !ok {
		writeGatewayError(c, http.StatusNotFound, 2003, "node does not exist")
		return
	}
	if !sourceHasGroup(src, group) {
		writeGatewayError(c, http.StatusNotFound, 2106, "group does not exist")
		return
	}
	metas := g.engine.ListTagMeta(node, group)
	tags := make([]neuronTag, 0, len(metas))
	for _, tm := range metas {
		tp := tm.Type
		rt := tm.ResolvedType
		if rt == 0 {
			rt = tp
		}
		attr := tm.Attribute
		if attr == 0 {
			attr = int(nb.TagAttrRead | nb.TagAttrSubscribe)
		}
		tags = append(tags, neuronTag{
			Type:         tp,
			Name:         tm.Name,
			Attribute:    attr,
			Precision:    tm.Precision,
			Decimal:      tm.Decimal,
			Bias:         tm.Bias,
			Address:      tm.Address,
			Description:  tm.Description,
			Unit:         tm.Unit,
			ResolvedType: rt,
		})
	}
	c.JSON(http.StatusOK, gin.H{"tags": tags})
}

func (g *Gateway) handleNodeState(c *gin.Context) {
	nodeFilter := strings.TrimSpace(c.Query("node"))
	states := make([]neuronNodeState, 0)
	for _, st := range g.engine.GetNodeStates() {
		if nodeFilter != "" && st.Node != nodeFilter {
			continue
		}
		states = append(states, neuronNodeState{
			Node:     st.Node,
			Running:  int(st.Running),
			Link:     int(st.Link),
			RTT:      0,
			LogLevel: "notice",
		})
	}
	c.JSON(http.StatusOK, gin.H{"states": states, "neuron_core": "notice"})
}

func (g *Gateway) handleGetSubscribe(c *gin.Context) {
	app := strings.TrimSpace(c.Query("app"))
	if app == "" {
		writeGatewayError(c, http.StatusBadRequest, 1002, "app is required")
		return
	}
	subs, err := g.engine.ListSubscriptions(app)
	if err != nil {
		writeEngineError(c, err)
		return
	}
	driverFilter := strings.TrimSpace(c.Query("driver"))
	groupFilter := strings.TrimSpace(c.Query("group"))
	groups := make([]neuronSubscribeGroup, 0, len(subs))
	for _, sub := range subs {
		if driverFilter != "" && !strings.Contains(sub.Source, driverFilter) {
			continue
		}
		if groupFilter != "" && !strings.Contains(sub.Group, groupFilter) {
			continue
		}
		groups = append(groups, subscriptionToJSON(sub))
	}
	c.JSON(http.StatusOK, gin.H{"groups": groups})
}

func (g *Gateway) handlePostSubscribe(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<20)
	var req neuronSubscribeInput
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		writeGatewayError(c, http.StatusBadRequest, 20100, "Request body invalid")
		return
	}
	sub, err := inputToSubscription(req.App, req.Driver, req.Group, req.Params, req.StaticTags)
	if err != nil {
		writeGatewayError(c, http.StatusBadRequest, 1002, err.Error())
		return
	}
	if err := g.engine.AddSubscription(sub); err != nil {
		writeEngineError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"error": 0})
}

func (g *Gateway) handlePutSubscribe(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<20)
	var req neuronSubscribeInput
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		writeGatewayError(c, http.StatusBadRequest, 20100, "Request body invalid")
		return
	}
	sub, err := inputToSubscription(req.App, req.Driver, req.Group, req.Params, req.StaticTags)
	if err != nil {
		writeGatewayError(c, http.StatusBadRequest, 1002, err.Error())
		return
	}
	if err := g.engine.UpdateSubscription(sub); err != nil {
		writeEngineError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"error": 0})
}

func (g *Gateway) handleDeleteSubscribe(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<20)
	var req neuronSubscribeInput
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		writeGatewayError(c, http.StatusBadRequest, 20100, "Request body invalid")
		return
	}
	app := strings.TrimSpace(req.App)
	driver := strings.TrimSpace(req.Driver)
	group := strings.TrimSpace(req.Group)
	if app == "" || driver == "" || group == "" {
		writeGatewayError(c, http.StatusBadRequest, 1002, "app, driver and group are required")
		return
	}
	if err := g.engine.DeleteSubscription(app, driver, group); err != nil {
		writeEngineError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"error": 0})
}

func (g *Gateway) handlePostSubscribes(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<20)
	var req neuronSubscribesInput
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		writeGatewayError(c, http.StatusBadRequest, 20100, "Request body invalid")
		return
	}
	app := strings.TrimSpace(req.App)
	if app == "" {
		writeGatewayError(c, http.StatusBadRequest, 1002, "app is required")
		return
	}
	subs := make([]nb.Subscription, 0, len(req.Groups))
	for _, item := range req.Groups {
		sub, err := inputToSubscription(app, item.Driver, item.Group, item.Params, item.StaticTags)
		if err != nil {
			writeGatewayError(c, http.StatusBadRequest, 1002, err.Error())
			return
		}
		subs = append(subs, sub)
	}
	if err := g.engine.BatchAddSubscriptions(app, subs); err != nil {
		writeEngineError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"error": 0})
}

func subscriptionToJSON(sub nb.Subscription) neuronSubscribeGroup {
	out := neuronSubscribeGroup{Driver: sub.Source, Group: sub.Group}
	if sub.Params != nil {
		if sub.Params.Topic != "" {
			out.Params = map[string]any{"topic": sub.Params.Topic}
		}
		if len(sub.Params.StaticTags) > 0 {
			out.StaticTags = copyAnyMap(sub.Params.StaticTags)
		}
	}
	return out
}

func inputToSubscription(app, driver, group string, params, staticTags map[string]any) (nb.Subscription, error) {
	app = strings.TrimSpace(app)
	driver = strings.TrimSpace(driver)
	group = strings.TrimSpace(group)
	if app == "" || driver == "" || group == "" {
		return nb.Subscription{}, errors.New("app, driver and group are required")
	}
	var sp *nb.SubscriptionParams
	if len(params) > 0 || len(staticTags) > 0 {
		sp = &nb.SubscriptionParams{}
		if len(params) > 0 {
			if topic, ok := params["topic"]; ok && topic != nil {
				s, ok := topic.(string)
				if !ok {
					return nb.Subscription{}, errors.New("params.topic must be string")
				}
				sp.Topic = s
			}
		}
		if len(staticTags) > 0 {
			sp.StaticTags = copyAnyMap(staticTags)
		}
	}
	return nb.Subscription{App: app, Source: driver, Group: group, Params: sp}, nil
}

func writeEngineError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, nb.ErrNodeNotFound):
		writeGatewayError(c, http.StatusNotFound, 2003, "node does not exist")
	case errors.Is(err, nb.ErrSubscriptionNotFound):
		writeGatewayError(c, http.StatusNotFound, 2106, "group does not exist")
	case errors.Is(err, nb.ErrSubscriptionExists):
		writeGatewayError(c, http.StatusConflict, 2102, "group already subscribed")
	case errors.Is(err, nb.ErrInvalidArgument):
		writeGatewayError(c, http.StatusBadRequest, 1002, "invalid argument")
	default:
		writeGatewayError(c, http.StatusInternalServerError, 1000, "internal error")
	}
}

func findSource(engine *nb.Engine, name string) (nb.SourceMeta, bool) {
	for _, src := range engine.ListSources() {
		if src.Name == name {
			return src, true
		}
	}
	return nb.SourceMeta{}, false
}

func sourceHasGroup(src nb.SourceMeta, group string) bool {
	for _, g := range src.Groups {
		if g == group {
			return true
		}
	}
	return false
}

func copyAnyMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
