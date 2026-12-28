package adminimport

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/cyphertext"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	ExitOK                  = 0
	ExitCSV                 = 2
	ExitBadRelationship     = 3
	ExitDuplicateID         = 4
	ExitConstraintViolation = 5
	ExitUnsupported         = 6
)

type Options struct {
	DatabaseName         string
	NodeSources          []string
	RelSources           []string
	DataDir              string
	Delimiter            rune
	ArrayDelimiter       rune
	VectorDelimiter      rune
	Quote                rune
	IDType               string
	NormalizeTypes       bool
	IgnoreExtraColumns   bool
	IgnoreEmptyStrings   bool
	BadTolerance         int
	SkipBadRelationships bool
	SkipDuplicateNodes   bool
	ReportFile           string
	SchemaFile           string
	BuildIndexes         bool
	ChunkSize            int
	Now                  time.Time
	Verbose              bool
}

type Report struct {
	DatabaseName          string        `json:"databaseName"`
	NodesImported         int64         `json:"nodesImported"`
	RelationshipsImported int64         `json:"relationshipsImported"`
	BadRelationships      int64         `json:"badRelationships"`
	DuplicateNodesSkipped int64         `json:"duplicateNodesSkipped"`
	IndexesBuilt          bool          `json:"indexesBuilt"`
	StartedAt             time.Time     `json:"startedAt"`
	CompletedAt           time.Time     `json:"completedAt"`
	Duration              time.Duration `json:"durationNanos"`
	Status                string        `json:"status"`
	Errors                []string      `json:"errors,omitempty"`
}

type Error struct {
	ExitCode         int
	Message          string
	LocalizedMessage localization.Message
	Err              error
}

// NewLocalizedError creates an import error with a stable exit code and message descriptor.
func NewLocalizedError(exitCode int, message localization.Message, err error) *Error {
	return &Error{ExitCode: exitCode, Message: message.Fallback, LocalizedMessage: message, Err: err}
}

func newImportError(exitCode int, message localization.Message, err error) *Error {
	return NewLocalizedError(exitCode, message, err)
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Err == nil {
		return e.Message
	}
	return e.Message + ": " + e.Err.Error()
}

func (e *Error) Unwrap() error { return e.Err }

func ImportFull(ctx context.Context, engine storage.Engine, opts Options) (Report, error) {
	opts = opts.withDefaults()
	report := Report{DatabaseName: opts.DatabaseName, StartedAt: time.Now(), Status: "failed"}
	if opts.DatabaseName == "" {
		return report, unsupported(localization.AdminImportDatabaseNameRequired())
	}
	if err := storage.ValidateDatabaseNamespace(opts.DatabaseName); err != nil {
		return report, err
	}
	if len(opts.NodeSources) == 0 {
		return report, unsupported(localization.AdminImportNodeSourceRequired())
	}
	if engine == nil {
		return report, unsupported(localization.AdminImportStorageEngineRequired())
	}
	if opts.IDType == "actual" {
		return report, unsupported(localization.AdminImportActualIDUnsupported())
	}
	if err := preflightSources(opts); err != nil {
		return report, err
	}

	target := storage.NewNamespacedEngine(engine, opts.DatabaseName)
	if err := ensureEmpty(ctx, target); err != nil {
		return report, err
	}

	bulkCtx := ctx
	if native, ok := engine.(*storage.BadgerEngine); ok {
		bulkCtx = native.OfflineImportBulkContext(ctx)
	}
	state := &importState{
		idMap:           make(map[string]storage.NodeID),
		relationshipIDs: make(map[storage.EdgeID]struct{}),
	}
	for _, sourceSpec := range opts.NodeSources {
		if err := importNodeSource(bulkCtx, target, opts, sourceSpec, state, &report); err != nil {
			report.Errors = append(report.Errors, err.Error())
			_ = writeReport(opts.ReportFile, report)
			return report, err
		}
	}
	for _, sourceSpec := range opts.RelSources {
		if err := importRelationshipSource(bulkCtx, target, opts, sourceSpec, state, &report); err != nil {
			report.Errors = append(report.Errors, err.Error())
			_ = writeReport(opts.ReportFile, report)
			return report, err
		}
	}
	if opts.SchemaFile != "" {
		if err := applySchema(ctx, target, opts.SchemaFile); err != nil {
			report.Errors = append(report.Errors, err.Error())
			_ = writeReport(opts.ReportFile, report)
			return report, newImportError(ExitConstraintViolation, localization.AdminImportSchemaApplicationFailed(), err)
		}
	}
	if opts.BuildIndexes {
		svc := search.NewService(target, search.DefaultVectorDimensions, nil)
		defer svc.Close()
		if opts.DataDir != "" {
			base := filepath.Join(opts.DataDir, "search", opts.DatabaseName)
			svc.SetPersistenceEnabled(true)
			svc.SetFulltextIndexPath(filepath.Join(base, "bm25"))
			svc.SetVectorIndexPath(filepath.Join(base, "vectors"))
			svc.SetHNSWIndexPath(filepath.Join(base, "hnsw"))
		}
		if err := svc.BuildIndexes(ctx); err != nil {
			report.Errors = append(report.Errors, err.Error())
			_ = writeReport(opts.ReportFile, report)
			return report, err
		}
		report.IndexesBuilt = true
	}
	report.Status = "success"
	report.CompletedAt = time.Now()
	report.Duration = report.CompletedAt.Sub(report.StartedAt)
	return report, writeReport(opts.ReportFile, report)
}

func (o Options) withDefaults() Options {
	if o.Delimiter == 0 {
		o.Delimiter = ','
	}
	if o.ArrayDelimiter == 0 {
		o.ArrayDelimiter = ';'
	}
	if o.VectorDelimiter == 0 {
		o.VectorDelimiter = ';'
	}
	if o.Quote == 0 {
		o.Quote = '"'
	}
	if o.IDType == "" {
		o.IDType = "string"
	}
	if o.ChunkSize <= 0 {
		o.ChunkSize = 1000
	}
	if o.Now.IsZero() {
		o.Now = time.Now()
	}
	return o
}

type importState struct {
	idMap            map[string]storage.NodeID
	relationshipIDs  map[storage.EdgeID]struct{}
	anonymousNodeSeq int
	edgeSeq          int
}

type sourceSpec struct {
	prefix []string
	files  []string
}

type headerKind int

const (
	kindProperty headerKind = iota
	kindID
	kindLabel
	kindIgnore
	kindStartID
	kindEndID
	kindType
	kindNamedEmbedding
)

type columnSpec struct {
	Name       string
	Kind       headerKind
	Type       string
	IDSpace    string
	VectorDims int
	EmbedKey   string
	Options    map[string]string
}

func importNodeSource(ctx context.Context, engine storage.Engine, opts Options, raw string, state *importState, report *Report) error {
	spec, err := parseSourceSpec(raw, true)
	if err != nil {
		return err
	}
	source, err := openCSVSource(spec.files, opts)
	if err != nil {
		return err
	}
	defer source.Close()

	header, err := source.ReadHeader()
	if err != nil {
		return csvErr(spec.files[0], 1, 0, err)
	}
	cols, err := parseHeader(header, true)
	if err != nil {
		return err
	}
	idCols := filterColumns(cols, kindID)
	namedEmbeddingDims := make(map[string]int)
	nodes := make([]*storage.Node, 0, opts.ChunkSize)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		record, filePath, rowNum, err := source.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return csvErr(filePath, rowNum, 0, err)
		}
		anonymousSeq := -1
		if len(idCols) == 0 {
			anonymousSeq = state.anonymousNodeSeq
			state.anonymousNodeSeq++
		}
		node, lookupKey, err := nodeFromRecord(record, filePath, cols, idCols, spec.prefix, opts, rowNum, anonymousSeq, namedEmbeddingDims)
		if err != nil {
			return err
		}
		if lookupKey != "" {
			if _, exists := state.idMap[lookupKey]; exists {
				if opts.SkipDuplicateNodes {
					report.DuplicateNodesSkipped++
					continue
				}
				return newImportError(ExitDuplicateID, localization.AdminImportDuplicateNodeID(rowNum), nil)
			}
			state.idMap[lookupKey] = node.ID
		}
		nodes = append(nodes, node)
		if len(nodes) >= opts.ChunkSize {
			if err := engine.BulkCreateNodes(ctx, nodes); err != nil {
				return err
			}
			report.NodesImported += int64(len(nodes))
			nodes = nodes[:0]
		}
	}
	if len(nodes) > 0 {
		if err := engine.BulkCreateNodes(ctx, nodes); err != nil {
			return err
		}
		report.NodesImported += int64(len(nodes))
	}
	return nil
}

func importRelationshipSource(ctx context.Context, engine storage.Engine, opts Options, raw string, state *importState, report *Report) error {
	spec, err := parseSourceSpec(raw, false)
	if err != nil {
		return err
	}
	source, err := openCSVSource(spec.files, opts)
	if err != nil {
		return err
	}
	defer source.Close()

	header, err := source.ReadHeader()
	if err != nil {
		return csvErr(spec.files[0], 1, 0, err)
	}
	cols, err := parseHeader(header, false)
	if err != nil {
		return err
	}
	startCols := filterColumns(cols, kindStartID)
	endCols := filterColumns(cols, kindEndID)
	typeCols := filterColumns(cols, kindType)
	relIDCols := filterColumns(cols, kindID)
	if len(startCols) == 0 || len(endCols) == 0 {
		return unsupported(localization.AdminImportRelationshipIDsRequired())
	}
	edges := make([]*storage.Edge, 0, opts.ChunkSize)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		record, filePath, rowNum, err := source.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return csvErr(filePath, rowNum, 0, err)
		}
		edgeSeq := state.edgeSeq
		state.edgeSeq++
		edge, skip, err := edgeFromRecord(record, filePath, cols, startCols, endCols, typeCols, relIDCols, spec.prefix, opts, state, rowNum, edgeSeq, report)
		if err != nil {
			return err
		}
		if skip {
			continue
		}
		edges = append(edges, edge)
		if len(edges) >= opts.ChunkSize {
			if err := engine.BulkCreateEdges(ctx, edges); err != nil {
				if errors.Is(err, storage.ErrAlreadyExists) {
					return newImportError(ExitDuplicateID, localization.AdminImportDuplicateRelationshipID(), err)
				}
				return err
			}
			report.RelationshipsImported += int64(len(edges))
			edges = edges[:0]
		}
	}
	if len(edges) > 0 {
		if err := engine.BulkCreateEdges(ctx, edges); err != nil {
			if errors.Is(err, storage.ErrAlreadyExists) {
				return newImportError(ExitDuplicateID, localization.AdminImportDuplicateRelationshipID(), err)
			}
			return err
		}
		report.RelationshipsImported += int64(len(edges))
	}
	return nil
}

// csvField is one field of a parsed CSV record: the text encoding/csv decoded
// and whether the source quoted it. The CSV convention writes a property the
// entity does not hold as an unquoted empty cell and the empty string as the
// quoted empty cell "", so encoding/csv decodes both to the same text and the
// quoted flag is what keeps them apart.
type csvField struct {
	Text   string
	Quoted bool
}

// Absent reports whether the source wrote no value for the field: an empty cell
// it did not quote.
func (f csvField) Absent() bool { return f.Text == "" && !f.Quoted }

// csvRecord is one parsed CSV data record.
type csvRecord []csvField

// fieldTexts returns the decoded text of every field.
func (r csvRecord) fieldTexts() []string {
	texts := make([]string, len(r))
	for i := range r {
		texts[i] = r[i].Text
	}
	return texts
}

func nodeFromRecord(record csvRecord, filePath string, cols []columnSpec, idCols []int, prefixLabels []string, opts Options, line int, anonymousSeq int, namedEmbeddingDims map[string]int) (*storage.Node, string, error) {
	props := make(map[string]any)
	named := make(map[string][]float32)
	labels := append([]string{}, prefixLabels...)
	idValues, idSpaces, badColumn, err := idValuesFromRecord(record, cols, idCols, opts)
	if err != nil {
		return nil, "", csvErr(filePath, line, badColumn+1, err)
	}
	idOrdinal := 0 // filterColumns returns ID columns in header order.
	for i, col := range cols {
		if i >= len(record) {
			continue
		}
		value := record[i].Text
		switch col.Kind {
		case kindID:
			if col.Name != "" {
				props[col.Name] = idValues[idOrdinal]
			}
			idOrdinal++
		case kindLabel:
			if value == "" {
				continue
			}
			labels = append(labels, splitList(value, opts.ArrayDelimiter)...)
		case kindProperty:
			// The bare empty cell holds no value; only the quoted empty cell is the
			// empty string.
			if record[i].Absent() {
				continue
			}
			if value == "" {
				// The quoted empty cell of an array column is the present empty list:
				// the bare empty cell of an absent property was handled above, and
				// export rejects an empty element, so the two never collide.
				if isArrayColumn(col) {
					props[col.Name] = []any{}
					continue
				}
				if opts.IgnoreEmptyStrings || !preserveEmptyStringProperty(col) {
					continue
				}
				props[col.Name] = ""
				continue
			}
			parsed, err := parsePropertyValue(value, col, opts)
			if err != nil {
				return nil, "", csvErr(filePath, line, i+1, err)
			}
			props[col.Name] = parsed
		case kindNamedEmbedding:
			if value == "" {
				continue
			}
			dims := col.VectorDims
			if dims == 0 {
				dims = namedEmbeddingDims[col.EmbedKey]
			}
			vec, err := parseVector(value, opts.VectorDelimiter, dims)
			if err != nil {
				return nil, "", csvErr(filePath, line, i+1, err)
			}
			if dims == 0 {
				namedEmbeddingDims[col.EmbedKey] = len(vec)
			}
			named[col.EmbedKey] = vec
		case kindIgnore:
		}
	}
	if len(record) > len(cols) && !opts.IgnoreExtraColumns {
		return nil, "", csvErr(filePath, line, len(cols)+1, fmt.Errorf("extra column without header"))
	}
	var id storage.NodeID
	var lookupKey string
	if len(idCols) > 0 {
		id = storage.NodeID(strings.Join(idValues, "|"))
		if storage.IsReservedNodeID(id) {
			return nil, "", csvErr(filePath, line, idCols[0]+1, storage.ErrInvalidID)
		}
		lookupKey = importIDKey(idSpaces, idValues)
	} else {
		id = storage.NodeID(fmt.Sprintf("_anon_%d", anonymousSeq))
	}
	node := &storage.Node{ID: id, Labels: uniqueNonEmpty(labels), Properties: props, CreatedAt: opts.Now, UpdatedAt: opts.Now}
	if len(named) > 0 {
		node.NamedEmbeddings = named
	}
	return node, lookupKey, nil
}

func edgeFromRecord(record csvRecord, filePath string, cols []columnSpec, startCols, endCols, typeCols, relIDCols []int, prefixType []string, opts Options, state *importState, line int, edgeSeq int, report *Report) (*storage.Edge, bool, error) {
	props := make(map[string]any)
	edgeID := fmt.Sprintf("rel_%d", edgeSeq)
	startValues, startSpaces, startCol, err := idValuesFromRecord(record, cols, startCols, opts)
	if err != nil {
		return nil, false, csvErr(filePath, line, startCol+1, err)
	}
	endValues, endSpaces, endCol, err := idValuesFromRecord(record, cols, endCols, opts)
	if err != nil {
		return nil, false, csvErr(filePath, line, endCol+1, err)
	}
	startID, ok := state.idMap[importIDKey(startSpaces, startValues)]
	if !ok {
		skip, relErr := badRelationship(opts, report, line, true)
		if relErr != nil {
			return nil, false, relErr
		}
		return nil, skip, nil
	}
	endID, ok := state.idMap[importIDKey(endSpaces, endValues)]
	if !ok {
		skip, relErr := badRelationship(opts, report, line, false)
		if relErr != nil {
			return nil, false, relErr
		}
		return nil, skip, nil
	}
	edgeType := ""
	if len(prefixType) > 0 {
		edgeType = prefixType[0]
	}
	for _, idx := range typeCols {
		if idx < len(record) && record[idx].Text != "" {
			edgeType = record[idx].Text
		}
	}
	if edgeType == "" {
		return nil, false, unsupported(localization.AdminImportRelationshipTypeRequired())
	}
	if len(relIDCols) > 0 {
		edgeValues, _, edgeIDCol, idErr := idValuesFromRecord(record, cols, relIDCols, opts)
		if idErr != nil {
			return nil, false, csvErr(filePath, line, edgeIDCol+1, idErr)
		}
		edgeID = strings.Join(edgeValues, "|")
	}
	edgeIDValue := storage.EdgeID(edgeID)
	if _, exists := state.relationshipIDs[edgeIDValue]; exists {
		return nil, false, newImportError(ExitDuplicateID, localization.AdminImportDuplicateRelationshipIDAtRow(line), nil)
	}
	state.relationshipIDs[edgeIDValue] = struct{}{}
	for i, col := range cols {
		if i >= len(record) {
			continue
		}
		if col.Kind != kindProperty {
			continue
		}
		value := record[i].Text
		if record[i].Absent() {
			continue
		}
		if value == "" {
			// The quoted empty cell of an array column is the present empty list:
			// the bare empty cell of an absent property was handled above, and
			// export rejects an empty element, so the two never collide.
			if isArrayColumn(col) {
				props[col.Name] = []any{}
				continue
			}
			if opts.IgnoreEmptyStrings || !preserveEmptyStringProperty(col) {
				continue
			}
			props[col.Name] = ""
			continue
		}
		parsed, err := parsePropertyValue(value, col, opts)
		if err != nil {
			return nil, false, csvErr(filePath, line, i+1, err)
		}
		props[col.Name] = parsed
	}
	return &storage.Edge{ID: edgeIDValue, StartNode: startID, EndNode: endID, Type: edgeType, Properties: props, CreatedAt: opts.Now, UpdatedAt: opts.Now, Confidence: 1.0}, false, nil
}

func badRelationship(opts Options, report *Report, line int, missingStart bool) (bool, error) {
	report.BadRelationships++
	if opts.BadTolerance > 0 && report.BadRelationships <= int64(opts.BadTolerance) {
		return true, nil
	}
	if opts.SkipBadRelationships && opts.BadTolerance <= 0 {
		return true, nil
	}
	if opts.BadTolerance > 0 && report.BadRelationships > int64(opts.BadTolerance) {
		if missingStart {
			return false, newImportError(ExitBadRelationship, localization.AdminImportBadStartToleranceExceeded(line, report.BadRelationships, opts.BadTolerance), nil)
		}
		return false, newImportError(ExitBadRelationship, localization.AdminImportBadEndToleranceExceeded(line, report.BadRelationships, opts.BadTolerance), nil)
	}
	if missingStart {
		return false, newImportError(ExitBadRelationship, localization.AdminImportBadStartRelationship(line), nil)
	}
	return false, newImportError(ExitBadRelationship, localization.AdminImportBadEndRelationship(line), nil)
}

func idValuesFromRecord(record csvRecord, cols []columnSpec, indexes []int, opts Options) ([]string, []string, int, error) {
	values := make([]string, 0, len(indexes))
	spaces := make([]string, 0, len(indexes))
	for _, idx := range indexes {
		if idx >= len(record) {
			return nil, nil, idx, fmt.Errorf("missing ID column")
		}
		if record[idx].Text == "" {
			return nil, nil, idx, fmt.Errorf("missing ID value")
		}
		value, err := canonicalID(record[idx].Text, opts.IDType)
		if err != nil {
			return nil, nil, idx, err
		}
		// Older exports wrote relationship slots as missing nodes. Do
		// not silently discard the links under --skip-bad-relationships.
		if (cols[idx].Kind == kindStartID || cols[idx].Kind == kindEndID) && storage.IsReservedNodeID(storage.NodeID(value)) {
			return nil, nil, idx, unsupported(localization.AdminCSVRelationshipEndpoint())
		}
		values = append(values, value)
		spaces = append(spaces, cols[idx].IDSpace)
	}
	return values, spaces, 0, nil
}

func parseHeader(header []string, node bool) ([]columnSpec, error) {
	cols := make([]columnSpec, len(header))
	for i, raw := range header {
		col, err := parseColumnSpec(strings.TrimSpace(raw), node)
		if err != nil {
			return nil, err
		}
		cols[i] = col
	}
	return cols, nil
}

func parseColumnSpec(raw string, node bool) (columnSpec, error) {
	if raw == "" {
		return columnSpec{Kind: kindIgnore}, nil
	}
	name, typ := splitNameType(raw)
	if name == "" {
		keyword, arg, opts := parseKeyword(typ)
		switch strings.ToUpper(keyword) {
		case "ID":
			return columnSpec{Kind: kindID, IDSpace: arg}, nil
		case "LABEL":
			return columnSpec{Kind: kindLabel}, nil
		case "IGNORE":
			return columnSpec{Kind: kindIgnore}, nil
		case "START_ID":
			return columnSpec{Kind: kindStartID, IDSpace: arg}, nil
		case "END_ID":
			return columnSpec{Kind: kindEndID, IDSpace: arg}, nil
		case "TYPE":
			return columnSpec{Kind: kindType}, nil
		case "EMBEDDING", "NAMED_EMBEDDING":
			dims := 0
			if d, ok := opts["dimensions"]; ok {
				parsed, err := strconv.Atoi(d)
				if err != nil {
					return columnSpec{}, unsupported(localization.AdminImportInvalidVectorDimensions(raw))
				}
				dims = parsed
			}
			return columnSpec{Kind: kindNamedEmbedding, EmbedKey: defaultString(arg, "default"), Options: opts, VectorDims: dims}, nil
		default:
			return columnSpec{}, unsupported(localization.AdminImportUnsupportedHeaderToken(raw))
		}
	}
	keyword, arg, opts := parseKeyword(typ)
	if strings.EqualFold(keyword, "ID") {
		return columnSpec{Name: name, Kind: kindID, IDSpace: arg}, nil
	}
	dims := 0
	if strings.EqualFold(keyword, "vector") {
		if d, ok := opts["dimensions"]; ok {
			parsed, err := strconv.Atoi(d)
			if err != nil {
				return columnSpec{}, unsupported(localization.AdminImportInvalidVectorDimensions(raw))
			}
			dims = parsed
		}
	}
	return columnSpec{Name: name, Kind: kindProperty, Type: strings.ToLower(keyword), IDSpace: arg, Options: opts, VectorDims: dims}, nil
}

func splitNameType(raw string) (string, string) {
	// Neo4j splits at the last type separator outside trailing options
	// and group arguments. A colon inside the property name stays literal.
	end := len(raw)
	if strings.HasSuffix(raw[:end], "}") {
		if open := strings.LastIndexByte(raw[:end], '{'); open >= 0 {
			end = open
		}
	}
	if strings.HasSuffix(raw[:end], ")") {
		if open := strings.LastIndexByte(raw[:end], '('); open >= 0 {
			end = open
		}
	}
	idx := strings.LastIndexByte(raw[:end], ':')
	if idx < 0 {
		return raw, "string"
	}
	return raw[:idx], raw[idx+1:]
}

func parseKeyword(raw string) (string, string, map[string]string) {
	options := make(map[string]string)
	base := raw
	if brace := strings.IndexRune(base, '{'); brace >= 0 {
		end := strings.LastIndex(base, "}")
		if end > brace {
			for _, part := range strings.Split(base[brace+1:end], ",") {
				key, val, ok := strings.Cut(strings.TrimSpace(part), ":")
				if ok {
					options[strings.TrimSpace(key)] = strings.TrimSpace(val)
				}
			}
			base = base[:brace]
		}
	}
	arg := ""
	if open := strings.IndexRune(base, '('); open >= 0 {
		if close := strings.LastIndex(base, ")"); close > open {
			arg = base[open+1 : close]
			base = base[:open]
		}
	}
	return base, arg, options
}

// isArrayColumn reports whether the column declares a list property, the only
// property shape the array delimiter encoding applies to.
func isArrayColumn(col columnSpec) bool {
	return strings.HasSuffix(col.Type, "[]")
}

func parsePropertyValue(value string, col columnSpec, opts Options) (any, error) {
	if isArrayColumn(col) {
		base := strings.TrimSuffix(col.Type, "[]")
		parts := splitList(value, opts.ArrayDelimiter)
		out := make([]any, 0, len(parts))
		for _, part := range parts {
			parsed, err := parseScalar(part, base, opts)
			if err != nil {
				return nil, err
			}
			out = append(out, parsed)
		}
		return out, nil
	}
	if col.Type == "vector" {
		return parseVector(value, opts.VectorDelimiter, col.VectorDims)
	}
	return parseScalar(value, col.Type, opts)
}

func parseScalar(value, typ string, opts Options) (any, error) {
	scalarType := strings.ToLower(defaultString(typ, "string"))
	switch scalarType {
	case "string", "char":
		return value, nil
	case "point":
		return parsePointProperty(value)
	case "date", "localtime", "time", "localdatetime", "duration":
		return parseTemporalProperty(scalarType, value)
	case "datetime":
		return parseDateTimeProperty(value)
	case "byte", "short", "int", "long":
		v, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, err
		}
		if opts.NormalizeTypes {
			return v, nil
		}
		return v, nil
	case "float", "double":
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, err
		}
		return v, nil
	case "boolean":
		v, err := strconv.ParseBool(strings.TrimSpace(value))
		if err != nil {
			return nil, err
		}
		return v, nil
	default:
		return nil, unsupported(localization.AdminImportUnsupportedPropertyType(typ))
	}
}

// parseTemporalProperty returns the Cypher temporal value a temporal column
// denotes, so the stored property keeps the type the column declares instead of
// becoming its text. The exported text is that value's canonical text, which
// this parser reads back with its date, time and zone-id components.
func parseTemporalProperty(kind, text string) (any, error) {
	value, ok, err := cypher.ParseTemporalText(kind, text)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("invalid %s: %s", kind, text)
	}
	return value, nil
}

// parsePointProperty returns the Cypher point a point column denotes. The
// exported text is the point's own text, for example
// point({srid:7203, x:1.5, y:-0.25}), which the Cypher point text parser reads
// back with its coordinate reference system and coordinates.
func parsePointProperty(text string) (any, error) {
	point, ok := cypher.ParsePointText(text)
	if !ok {
		return nil, fmt.Errorf("invalid point: %s", text)
	}
	return point, nil
}

// parseDateTimeProperty returns the Cypher datetime value a datetime column
// denotes, so the stored property keeps the type the column declares instead of
// becoming its text. The exported datetime text is that value's canonical text,
// which this parser reads back with its instant, offset and named zone.
func parseDateTimeProperty(text string) (any, error) {
	value, ok, err := cypher.ParseTemporalText("datetime", text)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("invalid datetime: %s", text)
	}
	return value, nil
}

func parseVector(value string, delim rune, dims int) ([]float32, error) {
	parts := splitList(value, delim)
	if dims > 0 && len(parts) != dims {
		return nil, fmt.Errorf("vector dimensions mismatch: expected %d, got %d", dims, len(parts))
	}
	out := make([]float32, 0, len(parts))
	for _, part := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(part), 32)
		if err != nil {
			return nil, err
		}
		out = append(out, float32(v))
	}
	return out, nil
}

func parseSourceSpec(raw string, node bool) (sourceSpec, error) {
	var prefix []string
	filesPart := raw
	if before, after, ok := strings.Cut(raw, "="); ok {
		prefix = strings.Split(before, ":")
		filesPart = after
	}
	files := splitList(filesPart, ',')
	if len(files) == 0 || files[0] == "" {
		return sourceSpec{}, unsupported(localization.AdminImportEmptySource())
	}
	for i := range files {
		files[i] = strings.TrimSpace(files[i])
	}
	if !node && len(prefix) > 1 {
		return sourceSpec{}, unsupported(localization.AdminImportRelationshipPrefixLimit())
	}
	return sourceSpec{prefix: uniqueNonEmpty(prefix), files: files}, nil
}

type csvSourceReader struct {
	files       []string
	opts        Options
	currentFile int
	reader      *csv.Reader
	custom      *customCSVReader
	raw         *csvRawInput
	closer      io.Closer
	rowInFile   int
	headerRead  bool
	currentPath string
	recordStart int64
}

func openCSVSource(files []string, opts Options) (*csvSourceReader, error) {
	if err := validateCSVQuote(opts.Delimiter, opts.Quote); err != nil {
		return nil, err
	}
	for _, path := range files {
		if _, err := os.Stat(path); err != nil {
			return nil, newImportError(ExitCSV, localization.AdminImportOpenCSVFailed(), err)
		}
	}
	return &csvSourceReader{files: files, opts: opts}, nil
}

func preflightSources(opts Options) error {
	for _, raw := range opts.NodeSources {
		spec, err := parseSourceSpec(raw, true)
		if err != nil {
			return err
		}
		if err := preflightCSVSource(spec.files, opts, true); err != nil {
			return err
		}
	}
	for _, raw := range opts.RelSources {
		spec, err := parseSourceSpec(raw, false)
		if err != nil {
			return err
		}
		if err := preflightCSVSource(spec.files, opts, false); err != nil {
			return err
		}
	}
	return nil
}

func preflightCSVSource(files []string, opts Options, node bool) error {
	source, err := openCSVSource(files, opts)
	if err != nil {
		return err
	}
	defer source.Close()

	header, err := source.ReadHeader()
	if err != nil {
		return csvErr(files[0], 1, 0, err)
	}
	cols, err := parseHeader(header, node)
	if err != nil {
		return err
	}
	if !node {
		if len(filterColumns(cols, kindStartID)) == 0 || len(filterColumns(cols, kindEndID)) == 0 {
			return unsupported(localization.AdminImportRelationshipIDsRequired())
		}
	}
	return nil
}

func (s *csvSourceReader) Close() error {
	if s.closer != nil {
		return s.closer.Close()
	}
	return nil
}

func (s *csvSourceReader) ReadHeader() ([]string, error) {
	if s.headerRead {
		return nil, io.EOF
	}
	if err := s.openCurrent(); err != nil {
		return nil, err
	}
	header, err := s.readRecord()
	if err != nil {
		return nil, err
	}
	s.headerRead = true
	s.rowInFile = 1
	return header.fieldTexts(), nil
}

func (s *csvSourceReader) Read() (csvRecord, string, int, error) {
	if !s.headerRead {
		return nil, s.currentPath, 0, io.EOF
	}
	for {
		if err := s.openCurrent(); err != nil {
			return nil, s.currentPath, s.rowInFile + 1, err
		}
		record, err := s.readRecord()
		if errors.Is(err, io.EOF) {
			if err := s.advanceFile(); err != nil {
				return nil, s.currentPath, s.rowInFile + 1, err
			}
			continue
		}
		if err != nil {
			return nil, s.currentPath, s.rowInFile + 1, err
		}
		s.rowInFile++
		return record, s.currentPath, s.rowInFile, nil
	}
}

func (s *csvSourceReader) openCurrent() error {
	if s.reader != nil || s.custom != nil {
		return nil
	}
	if s.currentFile >= len(s.files) {
		return io.EOF
	}
	path := s.files[s.currentFile]
	reader, closer, err := openOne(path)
	if err != nil {
		return err
	}
	if s.opts.Quote == '"' {
		raw := newCSVRawInput(reader)
		r := csv.NewReader(raw)
		r.Comma = s.opts.Delimiter
		r.LazyQuotes = false
		r.FieldsPerRecord = -1
		s.reader = r
		s.raw = raw
	} else {
		s.custom = newCustomCSVReader(reader, s.opts.Delimiter, s.opts.Quote)
	}
	s.closer = closer
	s.currentPath = path
	s.rowInFile = 0
	s.recordStart = 0
	return nil
}

// readRecord reads one CSV record and reports, per field, whether the source
// quoted it.
func (s *csvSourceReader) readRecord() (csvRecord, error) {
	if s.custom != nil {
		return s.custom.Read()
	}
	s.raw.beginRecord(s.recordStart)
	fields, err := s.reader.Read()
	if err != nil {
		return nil, err
	}
	s.recordStart = s.reader.InputOffset()
	if err := s.raw.checkReadAhead(s.recordStart); err != nil {
		return nil, err
	}
	record := make(csvRecord, len(fields))
	for i, field := range fields {
		line, column := s.reader.FieldPos(i)
		quoted, err := s.raw.fieldQuoted(line, column)
		if err != nil {
			return nil, err
		}
		record[i] = csvField{Text: field, Quoted: quoted}
	}
	return record, nil
}

// csvRawReadAhead bounds the bytes the recorder keeps past the record the parser
// just delivered. encoding/csv reads through a 4096-byte buffer, so retaining
// more than this past a record end means the recorder kept bytes of records it
// had already handed out.
const csvRawReadAhead = 64 << 10

// csvRawInput records the bytes encoding/csv reads from one decompressed source
// file so the reader can inspect the positions FieldPos reports. The byte at a
// field's start is the only place the CSV convention still separates a property
// the entity does not hold from an empty string, because encoding/csv decodes
// both cells to an empty field. The recorder keeps the record being parsed plus
// the parser's read-ahead, and discards every consumed byte at the next record
// boundary.
type csvRawInput struct {
	src    io.Reader
	buf    []byte // retained bytes, from start to offset
	start  int64  // absolute offset of buf[0], always a line start
	line   int    // 1-based line number of buf[0]
	offset int64  // absolute offset of the next byte src delivers
}

func newCSVRawInput(src io.Reader) *csvRawInput {
	return &csvRawInput{src: src, line: 1}
}

func (r *csvRawInput) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	r.buf = append(r.buf, p[:n]...)
	r.offset += int64(n)
	return n, err
}

// beginRecord discards the bytes of every record before offset, where the parser
// reported the previous record ended.
func (r *csvRawInput) beginRecord(offset int64) {
	if offset <= r.start || offset > r.offset {
		return
	}
	consumed := offset - r.start
	r.line += bytes.Count(r.buf[:consumed], []byte{'\n'})
	if cap(r.buf) > 2*csvRawReadAhead {
		// Do not keep a large completed record alive while subsequent small
		// records are imported. Only the parser's unread tail is still needed.
		r.buf = bytes.Clone(r.buf[consumed:])
	} else {
		r.buf = append(r.buf[:0], r.buf[consumed:]...)
	}
	r.start = offset
}

// checkReadAhead reports a recorder that kept bytes past the parser's
// read-ahead, which means it retained records it had already delivered.
func (r *csvRawInput) checkReadAhead(recordEnd int64) error {
	if r.offset-recordEnd > int64(csvRawReadAhead) {
		return fmt.Errorf("csv: retained %d bytes past the record ending at offset %d", r.offset-recordEnd, recordEnd)
	}
	return nil
}

// fieldQuoted reports whether the parser read the field at the given position as
// a quoted value. encoding/csv rejects a quote inside an unquoted field, so a
// field whose source text starts with the quote character was quoted.
func (r *csvRawInput) fieldQuoted(line, column int) (bool, error) {
	offset, err := r.fieldStart(line, column)
	if err != nil {
		return false, err
	}
	if offset == r.offset {
		// The file ended on an empty field, so there is no byte to inspect.
		return false, nil
	}
	if offset < r.start || offset > r.offset {
		return false, fmt.Errorf("csv: field at line %d column %d is outside the retained input", line, column)
	}
	return r.buf[offset-r.start] == '"', nil
}

// fieldStart translates a parser position into an absolute byte offset. The
// parser counts lines from the start of the input and columns in bytes from the
// start of the line.
func (r *csvRawInput) fieldStart(line, column int) (int64, error) {
	if line < r.line || column < 1 {
		return 0, fmt.Errorf("csv: field position line %d column %d precedes the retained input at line %d", line, column, r.line)
	}
	offset := r.start
	for l := r.line; l < line; l++ {
		next := bytes.IndexByte(r.buf[offset-r.start:], '\n')
		if next < 0 {
			return 0, fmt.Errorf("csv: retained input ends before line %d", line)
		}
		offset += int64(next) + 1
	}
	return offset + int64(column-1), nil
}

func (s *csvSourceReader) advanceFile() error {
	if s.closer != nil {
		_ = s.closer.Close()
		s.closer = nil
	}
	s.reader = nil
	s.custom = nil
	s.currentFile++
	if s.currentFile >= len(s.files) {
		return io.EOF
	}
	s.rowInFile = 0
	return nil
}

func openOne(path string) (io.Reader, io.Closer, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, newImportError(ExitCSV, localization.AdminImportOpenCSVFailed(), err)
	}
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			_ = f.Close()
			return nil, nil, newImportError(ExitCSV, localization.AdminImportOpenGzipCSVFailed(), err)
		}
		return gz, closers{gz, f}, nil
	}
	if strings.HasSuffix(path, ".zip") {
		zr, err := zip.OpenReader(path)
		if err != nil {
			_ = f.Close()
			return nil, nil, newImportError(ExitCSV, localization.AdminImportOpenZipCSVFailed(), err)
		}
		_ = f.Close()
		if len(zr.File) != 1 {
			_ = zr.Close()
			return nil, nil, unsupported(localization.AdminImportZipSingleFileRequired())
		}
		rc, err := zr.File[0].Open()
		if err != nil {
			_ = zr.Close()
			return nil, nil, newImportError(ExitCSV, localization.AdminImportOpenZipMemberFailed(), err)
		}
		return rc, closers{rc, zr}, nil
	}
	return f, f, nil
}

type closers []io.Closer

func (c closers) Close() error {
	var firstErr error
	for _, closer := range c {
		if err := closer.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func applySchema(ctx context.Context, engine storage.Engine, path string) error {
	if strings.EqualFold(filepath.Ext(path), ".json") {
		return applySchemaDefinition(ctx, engine, path)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	exec := cypher.NewStorageExecutor(engine)
	for _, stmt := range splitCypherStatements(string(contents)) {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := exec.Execute(ctx, stmt, nil); err != nil {
			return err
		}
	}
	return nil
}

func applySchemaDefinition(ctx context.Context, engine storage.Engine, path string) error {
	contents, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var def storage.SchemaDefinition
	if err := storage.DecodeSchemaDefinition(contents, &def); err != nil {
		return err
	}
	return engine.GetSchema().ReplaceDefinitionDurable(ctx, engine, &def)
}

func splitCypherStatements(source string) []string {
	// Hash-prefixed lines belong to the import script wrapper, not Cypher.
	// Remove wrapper/full-line comments only outside opaque Cypher tokens.
	var text strings.Builder
	lineStart := true
	for index := 0; index < len(source); {
		character := source[index]
		if lineStart && character == '#' {
			// Hash comments are the script wrapper's separate line grammar.
			end := strings.IndexAny(source[index:], "\r\n")
			if end < 0 {
				break
			}
			index += end
			continue
		}
		if lineStart && strings.HasPrefix(source[index:], "//") {
			index = cyphertext.CommentEnd(source, index)
			continue
		}
		if end, opaque := cyphertext.SkipToken(source, index); opaque {
			text.WriteString(source[index:end])
			index, lineStart = end, false
			continue
		}
		text.WriteByte(character)
		if character == '\n' || character == '\r' {
			lineStart = true
		} else if !cyphertext.IsWhitespaceAt(source, index) {
			lineStart = false
		}
		index++
	}
	script := text.String()
	var out []string
	for _, span := range cyphertext.StatementSpans(script) {
		out = append(out, strings.TrimSpace(script[span.Start:span.End]))
	}
	return out
}

func ensureEmpty(ctx context.Context, engine storage.Engine) error {
	nodes, err := engine.NodeCount(ctx)
	if err != nil {
		return err
	}
	edges, err := engine.EdgeCount(ctx)
	if err != nil {
		return err
	}
	if nodes != 0 || edges != 0 {
		return unsupported(localization.AdminImportTargetNotEmpty())
	}
	return nil
}

func writeReport(path string, report Report) error {
	if path == "" {
		return nil
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

func filterColumns(cols []columnSpec, kind headerKind) []int {
	var out []int
	for i, col := range cols {
		if col.Kind == kind {
			out = append(out, i)
		}
	}
	return out
}

func canonicalID(value, idType string) (string, error) {
	if strings.EqualFold(idType, "integer") {
		v, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(v, 10), nil
	}
	return value, nil
}

func importIDKey(spaces, values []string) string {
	return strings.Join(spaces, "\x1f") + "\x1e" + strings.Join(values, "\x1f")
}

func splitList(value string, delim rune) []string {
	parts := strings.Split(value, string(delim))
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func preserveEmptyStringProperty(col columnSpec) bool {
	if isArrayColumn(col) || strings.EqualFold(col.Type, "vector") {
		return false
	}
	switch strings.ToLower(defaultString(col.Type, "string")) {
	case "string", "char":
		return true
	default:
		return false
	}
}

func uniqueNonEmpty(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func defaultString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func csvErr(file string, row, col int, err error) error {
	where := fmt.Sprintf("row %d", row)
	if col > 0 {
		where += fmt.Sprintf(", column %d", col)
	}
	if file != "" {
		where = file + ": " + where
	}
	return newImportError(ExitCSV, localization.AdminImportCSVParseError(where), err)
}

func unsupported(message localization.Message) error {
	return newImportError(ExitUnsupported, message, nil)
}
