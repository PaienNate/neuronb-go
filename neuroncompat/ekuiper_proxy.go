package neuroncompat

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/gin-gonic/gin"
)

func (g *Gateway) handleEKuiperProxy(c *gin.Context) {
	if c.Request.Body != nil {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 32<<20)
	}
	target, err := g.buildUpstreamURL(c.Param("path"), c.Request.URL.RawQuery)
	if err != nil {
		writeGatewayError(c, http.StatusBadRequest, 20100, "invalid eKuiper request path")
		return
	}

	ctx := c.Request.Context()
	if g.st.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, g.st.timeout)
		defer cancel()
	}
	outReq, err := http.NewRequestWithContext(ctx, c.Request.Method, target.String(), c.Request.Body)
	if err != nil {
		writeGatewayError(c, http.StatusBadRequest, 20100, "invalid request")
		return
	}
	outReq.ContentLength = c.Request.ContentLength
	copyProxyHeaders(outReq.Header, c.Request.Header)
	outReq.Host = g.st.upstream.Host
	if g.st.upstreamAuth != nil {
		if g.st.upstreamAuth.BearerToken != "" {
			outReq.Header.Set("Authorization", "Bearer "+g.st.upstreamAuth.BearerToken)
		} else {
			outReq.SetBasicAuth(g.st.upstreamAuth.Username, g.st.upstreamAuth.Password)
		}
	}

	resp, err := g.st.httpClient.Do(outReq)
	if err != nil {
		writeGatewayError(c, http.StatusBadGateway, 502, "eKuiper upstream unavailable")
		return
	}
	defer resp.Body.Close()
	for k, vals := range resp.Header {
		if isHopByHopHeader(k) {
			continue
		}
		for _, v := range vals {
			c.Writer.Header().Add(k, v)
		}
	}
	c.Status(resp.StatusCode)
	_, _ = io.Copy(c.Writer, resp.Body)
}

func (g *Gateway) buildUpstreamURL(suffix, rawQuery string) (*url.URL, error) {
	if suffix == "" {
		suffix = "/"
	}
	cleaned := path.Clean("/" + suffix)
	if cleaned == "." || cleaned == "" {
		cleaned = "/"
	}
	basePath := strings.TrimRight(g.st.upstream.Path, "/")
	target := *g.st.upstream
	target.Path = basePath + cleaned
	target.RawPath = ""
	target.RawQuery = rawQuery
	target.Fragment = ""
	return &target, nil
}

func copyProxyHeaders(dst, src http.Header) {
	for k, vals := range src {
		if isHopByHopHeader(k) || strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Host") {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func isHopByHopHeader(k string) bool {
	switch http.CanonicalHeaderKey(k) {
	case "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length":
		return true
	}
	return false
}
