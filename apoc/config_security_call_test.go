package apoc

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConfigValidateSecurityCall(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Security.MaxCollectionSize = 2
	cfg.Security.AllowDynamicCreation = false

	require.ErrorContains(t, cfg.ValidateSecurityCall("apoc.coll.sum", []interface{}{[]int{1, 2, 3}}), "exceeds")
	require.ErrorContains(t, cfg.ValidateSecurityCall("APOC.COLL.toSet", []interface{}{[3]string{"a", "b", "c"}}), "exceeds")
	require.NoError(t, cfg.ValidateSecurityCall("apoc.coll.sum", []interface{}{[]int{1, 2}}))
	require.NoError(t, cfg.ValidateSecurityCall("apoc.text.join", []interface{}{[]int{1, 2, 3}}))
	require.ErrorContains(t, cfg.ValidateSecurityCall("apoc.create.uuid", nil), "disabled")
}
