package embed

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestVectorIdentityHoldsWhatMakesTheVectors changes every field of the configuration
// alone. A new field has to be named here with what it decides.
func TestVectorIdentityHoldsWhatMakesTheVectors(t *testing.T) {
	fields := map[string]struct {
		makesVectors bool
		change       func(*Config)
	}{
		"Provider":      {true, func(c *Config) { c.Provider = "openai" }},
		"APIURL":        {true, func(c *Config) { c.APIURL = "http://another:1" }},
		"APIPath":       {true, func(c *Config) { c.APIPath = "/another" }},
		"Model":         {true, func(c *Config) { c.Model = "another" }},
		"Dimensions":    {true, func(c *Config) { c.Dimensions = 7 }},
		"Mode":          {true, func(c *Config) { c.Mode = "another" }},
		"CtxType":       {true, func(c *Config) { c.CtxType = 1 }},
		"PoolingType":   {true, func(c *Config) { c.PoolingType = 2 }},
		"AttentionType": {true, func(c *Config) { c.AttentionType = 1 }},

		"APIKey":         {false, func(c *Config) { c.APIKey = "another" }},
		"Timeout":        {false, func(c *Config) { c.Timeout = time.Hour }},
		"ModelsDir":      {false, func(c *Config) { c.ModelsDir = "another" }},
		"GPULayers":      {false, func(c *Config) { c.GPULayers = 9 }},
		"WarmupInterval": {false, func(c *Config) { c.WarmupInterval = time.Hour }},
		"FlashAttn":      {false, func(c *Config) { c.FlashAttn = 1 }},
		"LazyMode":       {false, func(c *Config) { c.LazyMode = 2 }},
		"LazyModeSet":    {false, func(c *Config) { c.LazyModeSet = true }},
	}
	base := Config{Provider: "ollama", APIURL: "http://127.0.0.1:1", Model: "one", Dimensions: 4}
	identity := base.VectorIdentity(512, 50)
	typ := reflect.TypeOf(base)
	for i := range typ.NumField() {
		name := typ.Field(i).Name
		field, known := fields[name]
		require.True(t, known, "say what %s decides", name)
		changed := base
		field.change(&changed)
		require.NotEqual(t, base, changed, name)
		require.Equal(t, field.makesVectors, changed.VectorIdentity(512, 50) != identity, name)
	}
	require.NotEqual(t, identity, base.VectorIdentity(511, 50), "chunk size")
	require.NotEqual(t, identity, base.VectorIdentity(512, 51), "overlap")

	named := base
	named.APIPath, named.Provider, named.APIURL = DefaultAPIPath("ollama"), " Ollama ", base.APIURL+"/"
	require.Equal(t, identity, named.VectorIdentity(512, 50), "the same said in another way")
	secret := base
	secret.APIURL = "http://user:hidden@127.0.0.1:1"
	require.NotContains(t, secret.VectorIdentity(512, 50), "hidden")
	secret.APIURL = "http://127.0.0.1:1/base?api_key=hidden"
	other := secret
	other.APIPath = "/another"
	require.NotContains(t, secret.VectorIdentity(512, 50), "hidden")
	require.NotEqual(t, secret.VectorIdentity(512, 50), other.VectorIdentity(512, 50), "a key in the address does not swallow the path")
	renewed := secret
	renewed.APIURL = "http://127.0.0.1:1/base?api_key=renewed"
	require.Equal(t, secret.VectorIdentity(512, 50), renewed.VectorIdentity(512, 50), "another key makes no other vectors")
}
