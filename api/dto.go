package api

import nb "github.com/PaienNate/neuronb-go"

type PluginsResponse struct {
	Body struct {
		Plugins []nb.PluginMeta `json:"plugins"`
	}
}

type SchemaInput struct {
	Name string `path:"name" doc:"Plugin name or schema name (e.g. mqtt, kafka)"`
}

type SchemaResponse struct {
	Body struct {
		SchemaName string           `json:"schema_name"`
		Fields     []nb.SchemaField `json:"fields"`
	}
}

type SourcesResponse struct {
	Body struct {
		Sources []nb.SourceMeta `json:"sources"`
	}
}

type SourceGroupsInput struct {
	Source string `path:"source" doc:"Upstream source name"`
}

type SourceGroupsResponse struct {
	Body struct {
		Source string   `json:"source"`
		Groups []string `json:"groups"`
	}
}

type AppsResponse struct {
	Body struct {
		Nodes []nb.NodeInfo `json:"nodes"`
	}
}

type CreateAppInput struct {
	Body struct {
		Name   string `json:"name" minLength:"1" maxLength:"128" doc:"Northbound application name"`
		Plugin string `json:"plugin" minLength:"1" doc:"Registered northbound plugin name"`
	}
}

type AppResponse struct {
	Body nb.NodeInfo
}

type RenameAppInput struct {
	Name string `path:"name" doc:"Current application name"`
	Body struct {
		NewName string `json:"new_name" minLength:"1" maxLength:"128" doc:"New application name"`
	}
}

type AppNameInput struct {
	Name string `path:"name" doc:"Application name"`
}

type EmptyResponse struct{}

type AppStatesResponse struct {
	Body struct {
		States []nb.NodeStateSnapshot `json:"states"`
	}
}

type ControlAppInput struct {
	Name string `path:"name" doc:"Application name"`
	Body struct {
		Cmd string `json:"cmd" enum:"start,stop" doc:"Control action: start or stop"`
	}
}

type ControlAppResponse struct {
	Body nb.NodeStateSnapshot
}

type AppSettingResponse struct {
	Body struct {
		Node       string         `json:"node"`
		Configured bool           `json:"configured"`
		Params     map[string]any `json:"params"`
	}
}

type SaveAppSettingInput struct {
	Name string `path:"name" doc:"Application name"`
	Body struct {
		Params map[string]any `json:"params" doc:"Plugin configuration parameters"`
	}
}

type SaveAppSettingResponse struct {
	Body struct {
		Saved   bool            `json:"saved"`
		Running nb.RunningState `json:"running"`
		Warning string          `json:"warning,omitempty"`
	}
}

type LogLevelInput struct {
	Name string `path:"name" doc:"Application name"`
	Body struct {
		Level string `json:"level" default:"debug" enum:"debug,info,notice,warn,error"`
	}
}

type AppMetricsResponse struct {
	Body struct {
		Node           string             `json:"node"`
		Metrics        []nb.MetricItem    `json:"metrics"`
		History        []nb.MetricPoint   `json:"history"`
		RecentMessages []nb.RecentMessage `json:"recent_messages"`
	}
}

type SubscriptionsResponse struct {
	Body struct {
		Groups []nb.Subscription `json:"groups"`
	}
}

type SubscriptionInput struct {
	Name string `path:"name" doc:"Application name"`
	Body struct {
		Source string                 `json:"source" minLength:"1" doc:"Upstream source name"`
		Group  string                 `json:"group" minLength:"1" doc:"Upstream group name"`
		Params *nb.SubscriptionParams `json:"params,omitempty"`
	}
}

type BatchSubscriptionItem struct {
	Source string                 `json:"source" minLength:"1"`
	Group  string                 `json:"group" minLength:"1"`
	Params *nb.SubscriptionParams `json:"params,omitempty"`
}

type BatchSubscriptionsInput struct {
	Name string `path:"name" doc:"Application name"`
	Body struct {
		Groups []BatchSubscriptionItem `json:"groups" minItems:"1"`
	}
}

type DeleteSubscriptionInput struct {
	Name   string `path:"name" doc:"Application name"`
	Source string `query:"source" required:"true" doc:"Upstream source name"`
	Group  string `query:"group" required:"true" doc:"Upstream group name"`
}

// --- Neuron-compatible HTTP Read / Write Tag DTOs (/api/v2/read*, /api/v2/write*) ---

type ReadTagsInput struct {
	Body struct {
		Node  string   `json:"node" minLength:"1" doc:"Upstream source / device name"`
		Group string   `json:"group" minLength:"1" doc:"Upstream group name"`
		Name  string   `json:"name,omitempty" doc:"Optional substring filter on tag name"`
		Desc  string   `json:"desc,omitempty" doc:"Optional substring filter on tag metadata description"`
		Sync  bool     `json:"sync,omitempty" doc:"Accepted for Neuron API compatibility"`
		Tags  []string `json:"tags,omitempty" doc:"Optional exact tag name whitelist"`
	}
}

type ReadTagItem struct {
	Name     string         `json:"name"`
	Value    any            `json:"value,omitempty"`
	Error    int            `json:"error,omitempty"`
	Writable bool           `json:"writable"`
	Metas    map[string]any `json:"metas,omitempty"`
}

type ReadTagsResponse struct {
	Body struct {
		Timestamp int64         `json:"timestamp,omitempty"`
		Tags      []ReadTagItem `json:"tags"`
	}
}

type ReadTagsPaginateInput struct {
	Body struct {
		Node        string `json:"node" minLength:"1" doc:"Upstream source / device name"`
		Group       string `json:"group" minLength:"1" doc:"Upstream group name"`
		Name        string `json:"name,omitempty" doc:"Optional substring filter on tag name"`
		Desc        string `json:"desc,omitempty" doc:"Optional substring filter on tag metadata description"`
		Sync        bool   `json:"sync,omitempty" doc:"Accepted for Neuron API compatibility"`
		CurrentPage int    `json:"current_page,omitempty" default:"1" minimum:"1"`
		PageSize    int    `json:"page_size,omitempty" default:"50" minimum:"1" maximum:"1000"`
		IsError     bool   `json:"is_error,omitempty" doc:"When true, return only errored tags"`
	}
}

type ReadPaginateMeta struct {
	CurrentPage int `json:"current_page"`
	PageSize    int `json:"page_size"`
	Total       int `json:"total"`
}

type ReadTagsPaginateResponse struct {
	Body struct {
		Timestamp int64            `json:"timestamp,omitempty"`
		Meta      ReadPaginateMeta `json:"meta"`
		Tags      []ReadTagItem    `json:"tags"`
	}
}

type WriteTagInput struct {
	Body struct {
		Node  string `json:"node" minLength:"1" doc:"Target source / device name"`
		Group string `json:"group" minLength:"1" doc:"Target group name"`
		Tag   string `json:"tag" minLength:"1" doc:"Target tag name"`
		Value any    `json:"value" doc:"Value to write"`
	}
}

type WriteTagResponse struct {
	Body struct {
		Error int `json:"error"`
	}
}

type WriteTagPair struct {
	Tag   string `json:"tag" minLength:"1"`
	Value any    `json:"value"`
}

type WriteTagsInput struct {
	Body struct {
		Node  string         `json:"node" minLength:"1" doc:"Target source / device name"`
		Group string         `json:"group" minLength:"1" doc:"Target group name"`
		Tags  []WriteTagPair `json:"tags" minItems:"1"`
	}
}

type WriteTagResultItem struct {
	Group   string `json:"group,omitempty"`
	Tag     string `json:"tag"`
	Error   int    `json:"error"`
	Message string `json:"message,omitempty"`
}

type WriteTagsResponse struct {
	Body struct {
		Error int                  `json:"error"`
		Tags  []WriteTagResultItem `json:"tags"`
	}
}

type WriteGroupTagsBlock struct {
	Group string         `json:"group" minLength:"1"`
	Tags  []WriteTagPair `json:"tags" minItems:"1"`
}

type WriteGroupTagsInput struct {
	Body struct {
		Node   string                `json:"node" minLength:"1" doc:"Target source / device name"`
		Groups []WriteGroupTagsBlock `json:"groups" minItems:"1"`
	}
}

type WriteGroupTagsResponse struct {
	Body struct {
		Error   int                  `json:"error"`
		Results []WriteTagResultItem `json:"results"`
	}
}

// --- App Copy & Global Export / Import DTOs ---

type CopyAppInput struct {
	Name string `path:"name" doc:"Source application name"`
	Body struct {
		NewName string `json:"new_name" minLength:"1" maxLength:"128" doc:"Cloned application name"`
	}
}

type CopyNodeV2Input struct {
	Body struct {
		Name    string `json:"name" minLength:"1" maxLength:"128" doc:"Source application name"`
		NewName string `json:"new_name" minLength:"1" maxLength:"128" doc:"Cloned application name"`
	}
}

type ExportAppsInput struct {
	RedactSecrets bool `query:"redact_secrets" default:"false" doc:"Mask sensitive credentials as [REDACTED]"`
}

type ExportAppsResponse struct {
	Body nb.ExportAppsBundle
}

type ImportAppsInput struct {
	Body struct {
		Version    string           `json:"version,omitempty"`
		ExportedAt string           `json:"exported_at,omitempty"`
		Apps       []nb.ExportedApp `json:"apps"`
		Replace    bool             `json:"replace,omitempty" doc:"When true, remove non-singleton apps not present in the imported bundle"`
	}
}

type ImportAppsResponse struct {
	Body nb.ImportAppsResult
}

// --- OpenTelemetry Config DTOs ---

type OTelConfigInput struct {
	Body nb.OTelConfig
}

type OTelConfigResponse struct {
	Body nb.OTelConfig
}

// --- OPC UA / PKI Certificate Management DTOs ---

type CertNodeQueryInput struct {
	AppName string `query:"app_name" required:"true" doc:"Target OPC UA Server application name"`
}

type SelfSignCertInput struct {
	Body struct {
		AppName   string `json:"app_name" minLength:"1" doc:"Target OPC UA Server application name"`
		DaysValid int    `json:"days_valid,omitempty" default:"3650" minimum:"1" maximum:"36500" doc:"Certificate validity in days"`
	}
}

type UploadServerCertInput struct {
	Body struct {
		AppName string `json:"app_name" minLength:"1" doc:"Target OPC UA Server application name"`
		Cert    string `json:"cert" minLength:"1" doc:"PEM or base64-DER encoded X.509 server certificate"`
		Key     string `json:"key" minLength:"1" doc:"PEM or base64-DER encoded RSA private key"`
	}
}

type ServerCertResponse struct {
	Body struct {
		Exists bool               `json:"exists"`
		Cert   *nb.ServerCertInfo `json:"cert,omitempty"`
	}
}

type ClientCertsResponse struct {
	Body struct {
		Certs []nb.ClientCertInfo `json:"certs"`
	}
}

type ClientCertResponse struct {
	Body nb.ClientCertInfo
}

type UploadClientCertInput struct {
	Body struct {
		AppName string `json:"app_name" minLength:"1" doc:"Target OPC UA Server application name"`
		Cert    string `json:"cert" minLength:"1" doc:"PEM or base64-DER encoded X.509 client certificate"`
	}
}

type TrustClientCertInput struct {
	Body struct {
		AppName     string `json:"app_name" minLength:"1" doc:"Target OPC UA Server application name"`
		Fingerprint string `json:"fingerprint" minLength:"1" doc:"SHA-1 fingerprint of the rejected client certificate"`
	}
}

type DeleteClientCertInput struct {
	AppName     string `query:"app_name" required:"true" doc:"Target OPC UA Server application name"`
	Fingerprint string `query:"fingerprint" required:"true" doc:"SHA-1 fingerprint of the client certificate to delete"`
}
