package neuroncompat

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

// UpstreamAuth optionally injects credentials when proxying to eKuiper's REST API.
// Set either BearerToken or Username/Password, not both.
type UpstreamAuth struct {
	Username    string
	Password    string
	BearerToken string
}

// Options configures the optional NeuronEX-compatible gateway routes.
type Options struct {
	// Auth is required. /api/login uses Login; all other compatibility routes
	// require a valid Authorization: Bearer token from Verify.
	Auth AuthProvider

	// EKuiperAPI is the required base URL of the eKuiper REST API (for example
	// http://127.0.0.1:9081). It is fixed configuration: incoming Host/URL
	// parameters never select the upstream.
	EKuiperAPI string

	// EKuiperHTTPClient optionally supplies a pre-configured client (e.g. custom
	// TLS roots/certificates). Redirects are disabled regardless.
	EKuiperHTTPClient   *http.Client
	EKuiperTimeout      time.Duration
	EKuiperUpstreamAuth *UpstreamAuth

	// DefaultAppName is the NeuronEX-compatible eKuiper northbound application
	// name expected by taosExplorer (default "DataProcessing").
	DefaultAppName string
	// AutoProvisionDefaultApp creates/configures/starts the default eKuiper app
	// node if it does not exist at mount time. Requires the eKuiper plugin to be
	// registered in the Engine.
	AutoProvisionDefaultApp  bool
	DefaultEKuiperListenHost string
	DefaultEKuiperListenPort int

	// DefaultGroupIntervalMs is reported when a source/group interval was not
	// registered through Engine.SetGroupInterval (default 1000ms).
	DefaultGroupIntervalMs int
	// DefaultProtocol is the fallback node "plugin" string used by /api/neuron/node
	// and taosExplorer's rule protocol tag when no Plugin/TagMeta metadata is registered.
	DefaultProtocol string

	// AllowedRoles restricts authenticated gateway callers. Empty defaults to
	// ["Administrator"].
	AllowedRoles []string
}

type settings struct {
	auth            AuthProvider
	upstream        *url.URL
	httpClient      *http.Client
	upstreamAuth    *UpstreamAuth
	timeout         time.Duration
	defaultAppName  string
	autoProvision   bool
	listenHost      string
	listenPort      int
	groupInterval   int
	defaultProtocol string
	allowedRoles    map[string]struct{}
}

func normalizeSettings(engine *nb.Engine, opts Options) (*settings, error) {
	if engine == nil {
		return nil, errors.New("neuroncompat: engine is required")
	}
	if opts.Auth == nil {
		return nil, errors.New("neuroncompat: AuthProvider is required")
	}

	rawURL := strings.TrimSpace(opts.EKuiperAPI)
	if rawURL == "" {
		return nil, errors.New("neuroncompat: EKuiperAPI is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("neuroncompat: invalid EKuiperAPI: %w", err)
	}
	u.Scheme = strings.ToLower(u.Scheme)
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("neuroncompat: EKuiperAPI scheme must be http or https")
	}
	if u.Host == "" {
		return nil, errors.New("neuroncompat: EKuiperAPI host is required")
	}
	if u.User != nil {
		return nil, errors.New("neuroncompat: EKuiperAPI must not embed credentials; use EKuiperUpstreamAuth")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("neuroncompat: EKuiperAPI must not contain query or fragment")
	}
	if u.Path != "" {
		u.Path = strings.TrimRight(u.Path, "/")
		if u.Path == "/" {
			u.Path = ""
		}
	}

	timeout := opts.EKuiperTimeout
	if timeout == 0 {
		timeout = 15 * time.Second
	}
	if timeout < 0 {
		return nil, errors.New("neuroncompat: EKuiperTimeout must be non-negative")
	}

	var upstreamAuth *UpstreamAuth
	if opts.EKuiperUpstreamAuth != nil {
		a := *opts.EKuiperUpstreamAuth
		a.Username = strings.TrimSpace(a.Username)
		a.BearerToken = strings.TrimSpace(a.BearerToken)
		if a.BearerToken != "" && a.Username != "" {
			return nil, errors.New("neuroncompat: EKuiperUpstreamAuth cannot combine BearerToken and basic username")
		}
		if a.BearerToken == "" && a.Username == "" {
			return nil, errors.New("neuroncompat: EKuiperUpstreamAuth requires BearerToken or Username")
		}
		if a.BearerToken != "" && strings.ContainsAny(a.BearerToken, "\r\n") {
			return nil, errors.New("neuroncompat: invalid EKuiperUpstreamAuth bearer token")
		}
		upstreamAuth = &a
	}

	appName := strings.TrimSpace(opts.DefaultAppName)
	if appName == "" {
		appName = "DataProcessing"
	}
	if strings.Contains(appName, "/") {
		return nil, errors.New("neuroncompat: DefaultAppName must not contain '/'")
	}

	listenHost := strings.TrimSpace(opts.DefaultEKuiperListenHost)
	if listenHost == "" {
		listenHost = "0.0.0.0"
	}
	listenPort := opts.DefaultEKuiperListenPort
	if listenPort == 0 {
		listenPort = 7081
	}
	if listenPort < 1024 || listenPort > 65535 {
		return nil, fmt.Errorf("neuroncompat: invalid DefaultEKuiperListenPort %d", listenPort)
	}

	groupInterval := opts.DefaultGroupIntervalMs
	if groupInterval == 0 {
		groupInterval = 1000
	}
	if groupInterval < 0 {
		return nil, errors.New("neuroncompat: DefaultGroupIntervalMs must be non-negative")
	}

	defaultProtocol := strings.TrimSpace(opts.DefaultProtocol)
	if defaultProtocol == "" {
		defaultProtocol = "neuron"
	}

	allowedRoles := make(map[string]struct{})
	for _, r := range opts.AllowedRoles {
		r = strings.TrimSpace(r)
		if r != "" {
			allowedRoles[r] = struct{}{}
		}
	}
	if len(allowedRoles) == 0 {
		allowedRoles["Administrator"] = struct{}{}
	}

	var client *http.Client
	if opts.EKuiperHTTPClient != nil {
		cp := *opts.EKuiperHTTPClient
		client = &cp
	} else {
		client = &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	}
	// Never follow upstream redirects: preserves eKuiper status codes and removes
	// an SSRF redirect surface.
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	client.Timeout = 0 // enforced per-request via context timeout

	return &settings{
		auth:            opts.Auth,
		upstream:        u,
		httpClient:      client,
		upstreamAuth:    upstreamAuth,
		timeout:         timeout,
		defaultAppName:  appName,
		autoProvision:   opts.AutoProvisionDefaultApp,
		listenHost:      listenHost,
		listenPort:      listenPort,
		groupInterval:   groupInterval,
		defaultProtocol: defaultProtocol,
		allowedRoles:    allowedRoles,
	}, nil
}

func (s *settings) roleAllowed(role string) bool {
	_, ok := s.allowedRoles[strings.TrimSpace(role)]
	return ok
}
