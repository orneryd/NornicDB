package security

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAuthorizationHeaderRetainsBoundedInjectionChecks(t *testing.T) {
	require.NoError(t, ValidateAuthorizationHeaderValue("Bearer "+strings.Repeat("a", MaxTokenLength)))
	require.Error(t, ValidateAuthorizationHeaderValue("Bearer "+strings.Repeat("a", MaxTokenLength+1)))
	require.Error(t, ValidateAuthorizationHeaderValue("Bearer token\r\nInjected: yes"))
	require.Error(t, ValidateAuthorizationHeaderValue("Bearer token\x00suffix"))
	require.Error(t, ValidateHeaderValue(strings.Repeat("a", MaxHeaderLength+1)))
}
