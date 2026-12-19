package neuroncompat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
)

type principalCtxKey struct{}

func withPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalCtxKey{}, p)
}

// PrincipalFromContext returns the authenticated caller stored by requireAuth.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(principalCtxKey{}).(Principal)
	return p, ok
}

// Gateway holds the optional NeuronEX-compatible HTTP routes mounted under a Gin
// RouterGroup. Routes registered:
//
//	POST /api/login
//	GET  /api/neuron/node?type=1|2
//	GET  /api/neuron/group?node=...
//	GET  /api/neuron/tags?node=...&group=...
//	GET  /api/neuron/node/state
//	GET/POST/PUT/DELETE /api/neuron/subscribe
//	POST /api/neuron/subscribes
//	ANY  /api/ekuiper/*path  (reverse proxy to Options.EKuiperAPI)
type Gateway struct {
	engine *nb.Engine
	st     *settings
}

// Mount registers the compatibility routes on the supplied Gin router group.
// The group may carry any prefix (for example r.Group("/aaa")); taosExplorer
// preserves that prefix when composing API paths.
func Mount(grp *gin.RouterGroup, engine *nb.Engine, opts Options) (*Gateway, error) {
	if grp == nil {
		return nil, errors.New("neuroncompat: gin router group is required")
	}
	st, err := normalizeSettings(engine, opts)
	if err != nil {
		return nil, err
	}
	if err := ensureDefaultEKuiperApp(engine, st); err != nil {
		return nil, err
	}
	g := &Gateway{engine: engine, st: st}

	grp.POST("/api/login", g.handleLogin)
	secured := grp.Group("")
	secured.Use(g.requireAuth)
	secured.GET("/api/neuron/node", g.handleNodeList)
	secured.GET("/api/neuron/group", g.handleGroupList)
	secured.GET("/api/neuron/tags", g.handleTagList)
	secured.GET("/api/neuron/node/state", g.handleNodeState)
	secured.GET("/api/neuron/subscribe", g.handleGetSubscribe)
	secured.POST("/api/neuron/subscribe", g.handlePostSubscribe)
	secured.PUT("/api/neuron/subscribe", g.handlePutSubscribe)
	secured.DELETE("/api/neuron/subscribe", g.handleDeleteSubscribe)
	secured.POST("/api/neuron/subscribes", g.handlePostSubscribes)
	secured.Any("/api/ekuiper/*path", g.handleEKuiperProxy)
	return g, nil
}

// MountGin is a convenience wrapper around Mount(r.Group(prefix), ...).
func MountGin(r *gin.Engine, prefix string, engine *nb.Engine, opts Options) (*Gateway, error) {
	if r == nil {
		return nil, errors.New("neuroncompat: gin engine is required")
	}
	p := strings.TrimSpace(prefix)
	if p != "" {
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		p = strings.TrimRight(p, "/")
	}
	return Mount(r.Group(p), engine, opts)
}

func hasEKuiperPlugin(engine *nb.Engine) bool {
	for _, p := range engine.ListPlugins() {
		if p.Name == "eKuiper" || p.SchemaName == "ekuiper" {
			return true
		}
	}
	return false
}

func ensureDefaultEKuiperApp(engine *nb.Engine, st *settings) error {
	if !st.autoProvision {
		return nil
	}
	if !hasEKuiperPlugin(engine) {
		return errors.New("neuroncompat: AutoProvisionDefaultApp requires the eKuiper plugin to be registered")
	}
	name := st.defaultAppName
	node, err := engine.GetNode(name)
	if err != nil {
		if !errors.Is(err, nb.ErrNodeNotFound) {
			return fmt.Errorf("neuroncompat: lookup default app %q: %w", name, err)
		}
		if _, err := engine.CreateNode(name, "eKuiper"); err != nil {
			return fmt.Errorf("neuroncompat: create default eKuiper app %q: %w", name, err)
		}
		if err := engine.SetNodeSetting(name, map[string]any{
			"host": st.listenHost,
			"port": st.listenPort,
		}); err != nil {
			return fmt.Errorf("neuroncompat: configure default eKuiper app %q: %w", name, err)
		}
		return nil
	}
	if node.SchemaName != "ekuiper" && node.Plugin != "eKuiper" {
		return fmt.Errorf("neuroncompat: node %q exists but uses plugin %q, not eKuiper", name, node.Plugin)
	}
	_, configured, err := engine.GetNodeSetting(name)
	if err != nil {
		return fmt.Errorf("neuroncompat: read default app %q setting: %w", name, err)
	}
	if !configured {
		if err := engine.SetNodeSetting(name, map[string]any{
			"host": st.listenHost,
			"port": st.listenPort,
		}); err != nil {
			return fmt.Errorf("neuroncompat: configure default eKuiper app %q: %w", name, err)
		}
	}
	stNode, err := engine.GetNodeState(name)
	if err != nil {
		return fmt.Errorf("neuroncompat: read default app %q state: %w", name, err)
	}
	if stNode.Running != nb.RunningStateRunning {
		if _, err := engine.ControlNode(name, true); err != nil {
			return fmt.Errorf("neuroncompat: start default eKuiper app %q: %w", name, err)
		}
	}
	return nil
}

func (g *Gateway) requireAuth(c *gin.Context) {
	token, err := ExtractBearerToken(c.GetHeader("Authorization"))
	if err != nil {
		if errors.Is(err, ErrMissingToken) {
			abortGatewayError(c, http.StatusUnauthorized, 20203, "missing token")
			return
		}
		abortGatewayError(c, http.StatusUnauthorized, 20204, "invalid token")
		return
	}
	principal, err := g.st.auth.Verify(c.Request.Context(), token)
	if err != nil {
		abortGatewayError(c, http.StatusUnauthorized, 20204, "invalid token")
		return
	}
	if !g.st.roleAllowed(principal.Role) {
		abortGatewayError(c, http.StatusForbidden, 20301, "permission denied")
		return
	}
	c.Set("neuroncompat.principal", principal)
	c.Request = c.Request.WithContext(withPrincipal(c.Request.Context(), principal))
	c.Next()
}

func (g *Gateway) handleLogin(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 1<<20)
	var req LoginRequest
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		abortGatewayError(c, http.StatusBadRequest, 20100, "Request body invalid")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || req.Pass == "" {
		abortGatewayError(c, http.StatusBadRequest, 20100, "Request body invalid")
		return
	}
	resp, err := g.st.auth.Login(c.Request.Context(), req)
	if err != nil {
		abortGatewayError(c, http.StatusUnauthorized, 20202, "invalid username or password")
		return
	}
	if strings.TrimSpace(resp.Token) == "" {
		abortGatewayError(c, http.StatusInternalServerError, 1000, "internal error")
		return
	}
	role := strings.TrimSpace(resp.Role)
	if role == "" {
		role = "Administrator"
	}
	c.JSON(http.StatusOK, LoginResponse{Token: resp.Token, Role: role})
}

func writeGatewayError(c *gin.Context, status, code int, message string) {
	c.JSON(status, gin.H{"error": code, "message": message})
}

func abortGatewayError(c *gin.Context, status, code int, message string) {
	c.AbortWithStatusJSON(status, gin.H{"error": code, "message": message})
}
