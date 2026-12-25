package embed

import (
	"fmt"
	"strings"

	"github.com/orneryd/nornicdb/pkg/observability"
)

// DefaultAPIPath is the path at which provider is asked for embeddings when none is
// configured. A local model has none.
func DefaultAPIPath(provider string) string {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "local":
		return ""
	case "openai", "orca", "voyage":
		return "/v1/embeddings"
	default:
		return "/api/embeddings"
	}
}

// ModelIdentity names everything in the configuration that decides which vector the
// model makes of a chunk of text. Vectors of one identity do not stand for those of
// another. It leaves out what only decides where and how fast the model works: key,
// timeout, folder of the models, layers on the graphics card, flash attention, loading
// and warmup.
func (c Config) ModelIdentity() string {
	c = *ResolveProviderConfig(&c)
	path := c.APIPath
	if path == "" {
		path = DefaultAPIPath(c.Provider)
	}
	return fmt.Sprintf("provider=%q;mode=%q;model=%q;dimensions=%d;endpoint=%q;context=%d;pooling=%d;attention=%d",
		strings.ToLower(strings.TrimSpace(c.Provider)), c.Mode, c.Model, c.Dimensions,
		identityEndpoint(c.APIURL, path), c.CtxType, c.PoolingType, c.AttentionType)
}

// identityEndpoint is the address the requests go to, composed as they are, without
// its secrets. An address no request can be made of names itself.
func identityEndpoint(address, path string) string {
	endpoint := address
	if base, err := observability.NormalizeRequestBaseURL(address); err == nil {
		if composed, err := observability.ComposeRequestURL(base, path, observability.AppendRequestRoute); err == nil {
			endpoint = composed
		}
	}
	return observability.RedactURL(endpoint)
}

// VectorIdentity is ModelIdentity with what cuts a text into chunks: it names what
// makes the vectors of a text.
func (c Config) VectorIdentity(chunkSize, overlap int) string {
	return fmt.Sprintf("%s;chunk=%d;overlap=%d", c.ModelIdentity(), chunkSize, overlap)
}
