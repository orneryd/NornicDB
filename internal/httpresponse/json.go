// Package httpresponse owns common HTTP JSON response framing for API servers.
package httpresponse

import (
	"net/http"

	"github.com/orneryd/nornicdb/internal/jsontext"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

// WriteJSON writes the supplied status and standard JSON body. Encoding
// completes before the status is committed, so an invalid value cannot leave
// an empty success response. A transport write failure cannot be recovered
// after headers are committed.
func WriteJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	raw, err := jsontext.Marshal(value)
	if err != nil {
		writer.WriteHeader(http.StatusInternalServerError)
		_, _ = writer.Write([]byte("{\"error\":\"failed to encode JSON response\"}\n"))
		return
	}
	writer.WriteHeader(status)
	_, _ = writer.Write(append(raw, '\n'))
}

// WritePropertyJSON binds the property-number domain before the shared HTTP
// response owner writes headers and standard JSON. It adds no response framing
// or error policy of its own.
func WritePropertyJSON(writer http.ResponseWriter, status int, value any) {
	WriteJSON(writer, status, valueconvert.PropertyJSON.Prepare(value))
}
