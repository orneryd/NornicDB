package cypher

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"
	"unsafe"

	"github.com/orneryd/nornicdb/internal/collection"
	"github.com/orneryd/nornicdb/internal/jsontext"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// apoc.convert.toPythonJson, a NornicDB extension: a value as the exact JSON
// text another serializer writes, so a digest or name-based UUID of that
// text (apoc.util.sha256, uuid.v5) can be computed in the statement and
// equals the one computed outside it. apoc.convert.toJson writes APOC's
// JSON, whose number forms and spacing differ.
func init() {
	cypherfn.Register("apoc.convert.toPythonJson", apocConvertToPythonJSON, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
}

// pythonJSONProfile is how a profile writes JSON text.
type pythonJSONProfile struct {
	name string
	// itemSeparator and keySeparator stand between list or map items and
	// between a key and its value.
	itemSeparator, keySeparator string
	escapes                     jsontext.Escapes
	// nonFinite writes NaN and infinities as NaN, Infinity and -Infinity;
	// without it they are an error.
	nonFinite bool
	// stringDefault writes a temporal value or a byte array as the JSON
	// string of its Python text; without it they are an error.
	stringDefault bool
}

// pythonJSONProfiles are the profiles, each Python's json.dumps with the given
// arguments, applied to the values the Neo4j Python driver (6.x) receives:
//
//   - python-canonical: json.dumps(value, sort_keys=True,
//     separators=(",", ":"), ensure_ascii=False, allow_nan=False);
//   - python-sorted: json.dumps(value, sort_keys=True, default=str).
var pythonJSONProfiles = map[string]pythonJSONProfile{
	"python-canonical": {name: "python-canonical", itemSeparator: ",", keySeparator: ":", escapes: jsontext.EscapeRequired},
	"python-sorted":    {name: "python-sorted", itemSeparator: ", ", keySeparator: ": ", escapes: jsontext.EscapeNonASCII, nonFinite: true, stringDefault: true},
}

// pythonJSONDepthLimit is how many lists and maps may stand in one another:
// what json.dumps of Python 3.13 writes on Linux before it raises
// RecursionError, whatever sys.setrecursionlimit says (2,998 on Windows), or
// two or three fewer around a date. The walk needs about 2 KB of stack for each.
const pythonJSONDepthLimit = 9998

// pythonJSONWalk is where one call stands in its value: the entries
// written, for the statement's cancellation, and the containers open.
type pythonJSONWalk struct {
	progress apocCopyProgress
	depth    int
}

// open enters a list or map, or refuses one nested too deep.
func (w *pythonJSONWalk) open() error {
	if w.depth == pythonJSONDepthLimit {
		return localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgument",
			localization.CypherCorePythonJSONValueTooDeep(pythonJSONDepthLimit))
	}
	w.depth++
	return nil
}

// apocConvertToPythonJSON is apoc.convert.toPythonJson(value, config): value as the
// JSON text of config.profile (pythonJSONProfiles). In both profiles map keys are
// sorted by code point, integers are in decimal and floats Python's repr
// (convert.AppendPythonFloatText); a duration is the list [months, days,
// seconds, nanoseconds] and a point the list of its coordinates, as the
// driver's tuples are written. A null value is the text null.
func apocConvertToPythonJSON(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	if len(args) != 2 {
		return nil, argumentCountError("apoc.convert.toPythonJson", "2", len(args))
	}
	values, err := evalArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	config, isMap := apocMapValue(values[1])
	if !isMap && values[1] != nil {
		return nil, &cypherfn.TypeMismatchError{Function: "apoc.convert.toPythonJson", Expected: "Map", Value: values[1]}
	}
	name, isText := config["profile"].(string)
	profile, known := pythonJSONProfiles[name]
	if !known {
		if !isText {
			name = cypherTypeName(config["profile"])
		}
		return nil, localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgument",
			localization.CypherCorePythonJSONProfileUnknown(name))
	}
	progress, err := apocBeginCopy(workCtx)
	if err != nil {
		return nil, err
	}
	text, err := profile.appendValue(make([]byte, 0, 128), values[0], &pythonJSONWalk{progress: progress})
	if err != nil {
		return nil, err
	}
	if cap(text)-len(text) > len(text)/2 {
		return string(text), nil // a short text doesn't keep a larger buffer
	}
	// Nothing writes to the buffer any more: a long text isn't copied.
	return unsafe.String(unsafe.SliceData(text), len(text)), nil
}

// appendValue appends value's JSON text, ending at the statement's cancellation.
func (p pythonJSONProfile) appendValue(dst []byte, value interface{}, walk *pythonJSONWalk) ([]byte, error) {
	if err := walk.progress.entry(); err != nil {
		return nil, err
	}
	switch v := value.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		return strconv.AppendBool(dst, v), nil
	case string:
		return p.appendString(dst, v), nil
	}
	if number, numeric := valueconvert.ReadNumber(value); numeric {
		return p.appendNumber(dst, value, number)
	}
	if data, isBytes := value.([]byte); isBytes {
		if !p.stringDefault {
			return nil, p.unsupported(byteArrayTypeName)
		}
		return p.appendString(dst, pythonBytesText(data)), nil
	}
	if list, isList := valueconvert.ReadList(value); isList {
		return p.appendList(dst, list, walk)
	}
	if cypherValueKindOf(value) == valueKindMap {
		if entries, textKeys := valueconvert.StringKeyedMap(value); textKeys {
			return p.appendMap(dst, entries, walk)
		}
	}
	// The driver's tuples: a duration's four groups, a point's coordinates.
	if duration, isDuration := asCypherDuration(value); isDuration {
		months, days, seconds, nanos := durationGroups(duration)
		seconds, nanos = carryNanoseconds(seconds, nanos)
		return p.appendValue(dst, []int64{months, days, seconds, nanos}, walk)
	}
	if point, isPoint := pointValue(value); isPoint {
		return p.appendValue(dst, point.Coordinates(), walk)
	}
	if t, zoneID, hasDate, hasClock, zoned := temporalTruncationParts(value); p.stringDefault && (hasDate || hasClock) {
		text, readable := pythonTemporalText(t, zoneID, hasDate, hasClock, zoned)
		if !readable {
			return nil, p.unsupported(cypherTypeName(value) + " " + fmt.Sprint(value))
		}
		return p.appendString(dst, text), nil
	}
	return nil, p.unsupported(cypherTypeName(value))
}

// appendString reserves the text's length first, so that a long one is copied
// into the buffer once.
func (p pythonJSONProfile) appendString(dst []byte, text string) []byte {
	return jsontext.AppendStringEscaping(slices.Grow(dst, len(text)+2), text, p.escapes)
}

func (p pythonJSONProfile) appendNumber(dst []byte, value interface{}, number valueconvert.Number) ([]byte, error) {
	float, isFloat := number.Float()
	if !isFloat {
		dst, _ = valueconvert.AppendNumericText(dst, value)
		return dst, nil
	}
	if !p.nonFinite && (math.IsNaN(float) || math.IsInf(float, 0)) {
		return nil, localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgument",
			localization.CypherCorePythonJSONValueUnsupported(p.name, valueconvert.FormatFloat(float, 64)))
	}
	return valueconvert.AppendPythonFloatText(dst, float), nil
}

func (p pythonJSONProfile) appendList(dst []byte, list valueconvert.List, walk *pythonJSONWalk) ([]byte, error) {
	if err := walk.open(); err != nil {
		return nil, err
	}
	dst = append(dst, '[')
	for index := 0; index < list.Len(); index++ {
		if index > 0 {
			dst = append(dst, p.itemSeparator...)
		}
		var err error
		if dst, err = p.appendValue(dst, list.At(index), walk); err != nil {
			return nil, err
		}
	}
	walk.depth--
	return append(dst, ']'), nil
}

func (p pythonJSONProfile) appendMap(dst []byte, entries map[string]interface{}, walk *pythonJSONWalk) ([]byte, error) {
	if err := walk.open(); err != nil {
		return nil, err
	}
	dst = append(dst, '{')
	// Go orders strings by their UTF-8 bytes, which is code point order.
	for index, key := range collection.SortedKeys(entries) {
		if index > 0 {
			dst = append(dst, p.itemSeparator...)
		}
		dst = p.appendString(dst, key)
		dst = append(dst, p.keySeparator...)
		var err error
		if dst, err = p.appendValue(dst, entries[key], walk); err != nil {
			return nil, err
		}
	}
	walk.depth--
	return append(dst, '}'), nil
}

func (p pythonJSONProfile) unsupported(typeName string) error {
	return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
		localization.CypherCorePythonJSONValueUnsupported(p.name, typeName))
}

// pythonTemporalText is Python's str() of a temporal value (its parts as
// temporalTruncationParts reads them) as the driver has it, what json.dumps'
// default=str writes: 2024-01-02, 12:30:00.000000000+01:00,
// 2024-01-02T12:30:00.000000000+00:00. The driver holds an offset in whole
// minutes and moves a date-time's clock with it. It writes a named zone's
// offset by floor division, so -03:30 is -04:30; that offset is the driver's
// own only where its zone data agree with the server's (temporal_zoneinfo.zip).
//
// readable is false for a value the driver can't read: a year outside 1 to
// 9999, in UTC or in the zone (also the one day of year 0 that has a text), or a
// zone that pytz doesn't know (GMT+01:00).
func pythonTemporalText(t time.Time, zoneID string, hasDate, hasClock, zoned bool) (text string, readable bool) {
	layout := "15:04:05.000000000"
	if !hasClock {
		layout = "2006-01-02"
	} else if hasDate {
		layout = "2006-01-02T" + layout
	}
	if !zoned {
		return t.Format(layout), !hasDate || pythonYear(t)
	}
	minutes := pythonOffsetMinutes(t, zoneID != "")
	inZone := t.In(time.FixedZone("", int(minutes)*60))
	offset := inZone.Format("-07:00")
	if !hasDate { // a TIME keeps its clock
		return t.Format(layout) + offset, true
	}
	if zoneID != "" {
		hours := floorDivide(minutes, 60)
		offset = fmt.Sprintf("%+03d:%02d", hours, minutes-hours*60)
	}
	readable = pythonYear(t.UTC()) && pythonYear(inZone) && (zoneID == "" || temporalZoneFile(zoneID) != nil)
	return inZone.Format(layout) + offset, readable
}

// pythonYear reports whether Python's dates have t's year.
func pythonYear(t time.Time) bool { return t.Year() >= 1 && t.Year() <= 9999 }

// pythonOffsetMinutes is t's offset from UTC as the driver has it: a fixed one
// rounded down to the minute; a named zone's as pytz, the driver's zone
// library, reads it, rounded to the nearest minute and from the zone's changes
// within 32-bit Unix seconds only. An earlier instant has the zone's first
// offset, a later one its last.
func pythonOffsetMinutes(t time.Time, namedZone bool) int64 {
	if !namedZone {
		_, offset := t.Zone()
		return floorDivide(int64(offset), 60)
	}
	switch seconds := t.Unix(); {
	case seconds < math.MinInt32:
		t = time.Unix(math.MinInt64/2, 0).In(t.Location())
	case seconds > math.MaxInt32:
		t = time.Unix(math.MaxInt32, 0).In(t.Location())
	}
	_, offset := t.Zone()
	return floorDivide(int64(offset)+30, 60)
}

// pythonBytesText is Python's str() of bytes: b'…' (b"…" when it holds ' and
// no "), with \\, the quote, \t, \n and \r escaped and any other byte outside
// ' ' to '~' as \xhh.
func pythonBytesText(data []byte) string {
	const hex = "0123456789abcdef"
	quote := byte('\'')
	if bytes.IndexByte(data, '\'') >= 0 && bytes.IndexByte(data, '"') < 0 {
		quote = '"'
	}
	out := append(make([]byte, 0, len(data)+3), 'b', quote)
	for _, c := range data {
		switch c {
		case quote, '\\':
			out = append(out, '\\', c)
		case '\t':
			out = append(out, `\t`...)
		case '\n':
			out = append(out, `\n`...)
		case '\r':
			out = append(out, `\r`...)
		default:
			if c < ' ' || c > '~' {
				out = append(out, '\\', 'x', hex[c>>4], hex[c&0xf])
			} else {
				out = append(out, c)
			}
		}
	}
	return string(append(out, quote))
}
