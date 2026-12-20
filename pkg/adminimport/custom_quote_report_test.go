package adminimport

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestAdminCSVCustomQuoteRoundTrip(t *testing.T) {
	for _, quote := range []rune{'\'', '«'} {
		t.Run(string(quote), func(t *testing.T) {
			ctx := context.Background()
			source := newRoundTripSource(t)
			want := []*storage.Node{
				{ID: "one", Labels: []string{"Person"}, Properties: map[string]any{"text": "it's, \"quoted\"\nagain «yes»", "empty": ""}},
				{ID: "two", Labels: []string{"Person"}, Properties: map[string]any{"text": "\"ordinary quote\""}},
			}
			for _, node := range want {
				_, err := source.CreateNode(ctx, node)
				require.NoError(t, err)
			}
			dest, outDir := roundTripNeo4jCSVWithOptions(t, source,
				Neo4jCSVExportOptions{Quote: quote}, Options{Quote: quote})
			for _, node := range want {
				got, err := dest.GetNode(ctx, node.ID)
				require.NoError(t, err)
				require.Equal(t, node.Properties, got.Properties)
			}
			csv := readExportedFile(t, outDir, "nodes.csv")
			require.Contains(t, csv, string(quote)+string(quote), "present empty value must be quoted")
		})
	}
}

func TestCustomCSVReaderQuotednessAndStrictErrors(t *testing.T) {
	reader := newCustomCSVReader(strings.NewReader("id,value,other\r\n\r\none,«line 1\r\nline 2«,««,\r\ntwo,ordinary \"quote\",last\n"), ',', '«')
	header, err := reader.Read()
	require.NoError(t, err)
	require.Equal(t, csvRecord{{Text: "id"}, {Text: "value"}, {Text: "other"}}, header)
	first, err := reader.Read()
	require.NoError(t, err)
	require.Equal(t, csvRecord{{Text: "one"}, {Text: "line 1\nline 2", Quoted: true}, {Text: "", Quoted: true}, {Text: ""}}, first)
	second, err := reader.Read()
	require.NoError(t, err)
	require.Equal(t, csvRecord{{Text: "two"}, {Text: `ordinary "quote"`}, {Text: "last"}}, second)
	_, err = reader.Read()
	require.ErrorIs(t, err, io.EOF)

	for _, input := range []string{"bare«quote", "«unterminated", "«closed«tail"} {
		t.Run(input, func(t *testing.T) {
			_, err := newCustomCSVReader(strings.NewReader(input), ',', '«').Read()
			require.Error(t, err)
		})
	}
}
