package server

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/stretchr/testify/require"
)

type sciEvidenceDoc struct {
	ID        string `json:"_id"`
	Title     string
	Text      string
	Embedding []float32
}
type sciEvidenceSentence struct {
	Paper  string
	Index  int
	Text   string
	Vector int
}

func (s sciEvidenceSentence) key() string { return fmt.Sprintf("%s:%d", s.Paper, s.Index) }

func sciReadJSONL[T any](t *testing.T, path string) []T {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	var rows []T
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 2*1024*1024)
	for sc.Scan() {
		var row T
		require.NoError(t, json.Unmarshal(sc.Bytes(), &row))
		rows = append(rows, row)
	}
	require.NoError(t, sc.Err())
	return rows
}

var sciResult = regexp.MustCompile(`(?i)\b(?:results?|found|show(?:ed|s|n)?|observed|associated|increased?|decreased?|significan\w*|differ\w*|reduc\w*|higher|lower|estimated|demonstrat\w*|indicat\w*|predicted|greater|improv\w*)\b`)
var sciNegation = regexp.MustCompile(`(?i)\b(?:not|no|neither|never|without)\b`)
var sciDuration = regexp.MustCompile(`(?i)\b([0-9]+(?:\.[0-9]+)?|one|two|three|four|five|six|seven|eight|nine|ten|twelve)[ -]+(hours?|days?|weeks?|months?|years?)\b`)
var sciRelativeOrder = regexp.MustCompile(`(?i)\b(before|after|subsequent(?:ly)?|prior to|postoperative|prenatal|postnatal|perinatal)\b`)
var sciYear = regexp.MustCompile(`(?i)\b(?:since|during|from|between|in) ((?:19|20)[0-9]{2})\b`)

// Preserve the role of a reported time. This parser proposes source-local
// fields only. The original sentence remains the evidence.
func sciTimeKeys(text string) []string {
	text = strings.ToLower(text)
	keys := make(map[string]bool)
	numberNames := []string{"", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "", "twelve"}
	for _, m := range sciDuration.FindAllStringSubmatchIndex(text, -1) {
		number, unit := text[m[2]:m[3]], strings.TrimSuffix(text[m[4]:m[5]], "s")
		value, err := strconv.ParseFloat(number, 64)
		if err != nil {
			for i, name := range numberNames {
				if name == number {
					value = float64(i)
					break
				}
			}
		}
		pre := text[max(0, m[0]-24):m[0]]
		post := text[m[1]:min(len(text), m[1]+28)]
		kind := "duration"
		switch {
		case strings.Contains(pre, "age of") || strings.HasPrefix(post, " of age") || strings.HasPrefix(post, " old"):
			kind = "age"
		case strings.Contains(pre, "follow-up") || strings.HasPrefix(post, " follow-up") || strings.HasSuffix(pre, "at "):
			kind = "follow_up"
		case strings.HasPrefix(post, " before"), strings.HasPrefix(post, " after"):
			kind = "offset"
		case strings.HasSuffix(pre, "after ") || strings.HasSuffix(pre, "by "):
			kind = "follow_up"
		}
		if unit == "week" {
			unit = "day"
			value *= 7
		}
		keys[fmt.Sprintf("%s:%g:%s", kind, value, unit)] = true
	}
	for _, m := range sciYear.FindAllStringSubmatch(text, -1) {
		keys["calendar:"+m[1]] = true
	}
	for _, m := range sciRelativeOrder.FindAllStringSubmatch(text, -1) {
		role := m[1]
		if role == "prior to" {
			role = "before"
		}
		if strings.HasPrefix(role, "subsequent") {
			role = "after"
		}
		keys["order:"+role] = true
	}
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func sciLoadVectors(t *testing.T, path string) [][]float32 {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	info, err := f.Stat()
	require.NoError(t, err)
	require.Zero(t, info.Size()%4096)
	buf := make([]byte, 4096)
	vectors := make([][]float32, 0, info.Size()/4096)
	reader := bufio.NewReaderSize(f, 1<<20)
	for i := int64(0); i < info.Size()/4096; i++ {
		_, err := io.ReadFull(reader, buf)
		require.NoError(t, err)
		v := make([]float32, 1024)
		for j := range v {
			v[j] = math.Float32frombits(binary.LittleEndian.Uint32(buf[j*4:]))
		}
		vector.NormalizeInPlace(v)
		vectors = append(vectors, v)
	}
	return vectors
}
