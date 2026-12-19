package webui

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"

	"github.com/danielgtaylor/huma/v2"
	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/api"
	"github.com/PaienNate/neuronb-go/neuroncompat"
)

//go:embed all:dist
var distFS embed.FS

// AssetsFS returns the sub-filesystem rooted at the built Vite dist directory.
func AssetsFS() fs.FS {
	sub, err := fs.Sub(distFS, "dist")
	if err != nil {
		panic(err)
	}
	return sub
}

// Re-export api.MountOption helpers so callers importing only northbound-kit/webui
// can attach host authentication, RBAC/audit write guards, or disable write APIs directly.
type MountOption = api.MountOption

var (
	WithAuthMiddleware  = api.WithAuthMiddleware
	WithWriteMiddleware = api.WithWriteMiddleware
	WithDisableWriteAPI = api.WithDisableWriteAPI
)

// MountGin is the one-line integration entry point for Go + Gin applications.
// It mounts both the Huma REST/OpenAPI endpoints (/api/v1/*, /api/v2/*, /docs, /openapi.json)
// and the embedded 1:1 Neuron Northbound UI under `prefix` ("" or "/" for root,
// or e.g. "/northbound" for sub-path mounting).
//
// Pass WithAuthMiddleware(...) to protect all API endpoints with your host platform's
// authentication middleware while leaving static UI assets (/, /assets/*) accessible.
func MountGin(r *gin.Engine, prefix string, engine *nb.Engine, opts ...MountOption) huma.API {
	cleanPrefix := strings.TrimRight(prefix, "/")
	hAPI := api.MountGin(r, cleanPrefix, engine, opts...)

	sub := AssetsFS()
	fileServer := http.FileServer(http.FS(sub))

	serveIndex := func(c *gin.Context) {
		data, err := fs.ReadFile(sub, "index.html")
		if err != nil {
			c.String(http.StatusInternalServerError, "embedded UI not found")
			return
		}
		c.Data(http.StatusOK, "text/html; charset=utf-8", data)
	}

	if cleanPrefix == "" {
		r.GET("/", serveIndex)
		r.GET("/index.html", serveIndex)
		r.GET("/assets/*filepath", gin.WrapH(fileServer))
	} else {
		// Redirect /northbound -> /northbound/ so relative ./assets/ resolves properly.
		r.GET(cleanPrefix, func(c *gin.Context) {
			c.Redirect(http.StatusMovedPermanently, cleanPrefix+"/")
		})
		r.GET(cleanPrefix+"/", serveIndex)
		r.GET(cleanPrefix+"/index.html", serveIndex)
		stripped := http.StripPrefix(cleanPrefix, fileServer)
		r.GET(cleanPrefix+"/assets/*filepath", gin.WrapH(stripped))
	}

	return hAPI
}

// MountNeuronEXCompat optionally mounts the NeuronEX-compatible gateway routes
// (POST /api/login, /api/neuron/*, /api/ekuiper/*) under prefix on r.
// It returns an error when auth/eKuiper configuration is invalid.
func MountNeuronEXCompat(r *gin.Engine, prefix string, engine *nb.Engine, opts neuroncompat.Options) (*neuroncompat.Gateway, error) {
	return neuroncompat.MountGin(r, prefix, engine, opts)
}
