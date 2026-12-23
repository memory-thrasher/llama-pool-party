package server

// API Request/Response types

type inviteUserReq struct {
	Email       string `json:"email"`
	DisplayName string `json:"display_name"`
}

type userResponse struct {
	ID          string          `json:"id"`
	Email       string          `json:"email"`
	DisplayName string          `json:"display_name"`
	Role        string          `json:"role"`
	Status      string          `json:"status"`
	CreatedAt   string          `json:"created_at"`
	ActivatedAt string          `json:"activated_at,omitempty"`
	Tokens      []tokenResponse `json:"tokens,omitempty"`
}

type tokenResponse struct {
	ID        string `json:"id"` // needed by the revoke endpoints
	Name      string `json:"name"`
	CreatedAt string `json:"created_at"`
	RevokedAt string `json:"revoked_at,omitempty"`
}

type inviteUserResp struct {
	User  userResponse `json:"user"`
	Token string       `json:"token"`
}

type listUsersResp struct {
	Users []userWithTokens `json:"users"`
}

type userWithTokens struct {
	userResponse
	Tokens []tokenResponse `json:"tokens"`
}

type revokeTokenReq struct {
	TokenID string `json:"token_id"`
}

type meResponse struct {
	User   userResponse    `json:"user"`
	Tokens []tokenResponse `json:"tokens"`
}

// Direct-intake read surface (WS-20): the router's pool-class shapes
// (llama.cpp-pool server-models.cpp, get_router_models / get_router_props).

type oaiModelStatus struct {
	Value string `json:"value"`
	Args  string `json:"args"`
}

type oaiModelMeta struct {
	NCtx      int `json:"n_ctx"`
	NCtxTrain int `json:"n_ctx_train"`
}

type oaiModelPool struct {
	MemberCount int `json:"member_count"`
	MinCtx      int `json:"min_ctx"`
	MaxCtx      int `json:"max_ctx"`
}

// oaiArchitecture mirrors the router's per-model architecture object
// (server-models.cpp): input_modalities drives client capability detection
// (pi's read tool strips images for models without "image" in input).
type oaiArchitecture struct {
	InputModalities  []string `json:"input_modalities"`
	OutputModalities []string `json:"output_modalities"`
}

// oaiModel is one GET /models entry: a pool class advertised as loaded.
type oaiModel struct {
	ID            string          `json:"id"`
	Aliases       []string        `json:"aliases"`
	Tags          []string        `json:"tags"`
	Object        string          `json:"object"`
	OwnedBy       string          `json:"owned_by"`
	Created       int64           `json:"created"`
	Status        oaiModelStatus  `json:"status"`
	Architecture  oaiArchitecture `json:"architecture"`
	ContextLength int             `json:"context_length"`
	Meta          oaiModelMeta    `json:"meta"`
	Pool          oaiModelPool    `json:"pool"`
}

type oaiModelList struct {
	Data   []oaiModel `json:"data"`
	Object string     `json:"object"`
}

type oaiGenerationSettings struct {
	Params map[string]any `json:"params"`
	NCtx   int            `json:"n_ctx"`
}

// oaiProps is GET /props. It never carries connect_code, auth creds, or
// prompt data (D-DI-4); the router-local fields hold fixed coordinator values.
type oaiProps struct {
	Role                      string                `json:"role"`
	MaxInstances              int                   `json:"max_instances"`
	ModelsAutoload            bool                  `json:"models_autoload"`
	ModelAlias                string                `json:"model_alias"`
	ModelPath                 string                `json:"model_path"`
	DefaultGenerationSettings oaiGenerationSettings `json:"default_generation_settings"`
	NCtx                      *int                  `json:"n_ctx,omitempty"`
	UISettings                map[string]any        `json:"ui_settings"`
	BuildInfo                 string                `json:"build_info"`
	CORSProxyEnabled          bool                  `json:"cors_proxy_enabled"`
	UIAgent                   *bool                 `json:"ui_agent,omitempty"`
}
