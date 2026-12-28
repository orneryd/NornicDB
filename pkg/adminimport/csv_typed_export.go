package adminimport

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const csvExportPartsDir = "nornicdb-csv-parts"
const csvExportPartsMarker = "FORMAT"
const csvExportPartsFormat = "nornicdb-csv-export-parts-v1\n"

type csvPropertyShape struct {
	kind, scalar string
	dimensions   int
}

// csvTypedGroups partitions entities only on property keys whose CSV types
// disagree. Sparse ordinary properties can share their existing headers.
func csvTypedGroups[T any](entities []T, properties func(T) map[string]any) [][]T {
	first := make(map[string]csvPropertyShape)
	conflicts := make(map[string]bool)
	for _, entity := range entities {
		for key, value := range properties(entity) {
			if value == nil || conflicts[key] {
				continue
			}
			kind, scalar, dimensions := inferValueShape(value)
			shape := csvPropertyShape{kind, scalar, dimensions}
			if old, ok := first[key]; ok && old != shape {
				conflicts[key] = true
			} else {
				first[key] = shape
			}
		}
	}
	if len(conflicts) == 0 {
		return [][]T{entities}
	}
	keys := make([]string, 0, len(conflicts))
	for key := range conflicts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	byShape := make(map[string][]T)
	for _, entity := range entities {
		props := properties(entity)
		var signature strings.Builder
		for _, key := range keys {
			if value := props[key]; value != nil {
				kind, scalar, dimensions := inferValueShape(value)
				signature.WriteString(kind)
				signature.WriteByte('/')
				signature.WriteString(scalar)
				signature.WriteByte('/')
				signature.WriteString(strconv.Itoa(dimensions))
			}
			signature.WriteByte(';')
		}
		shape := signature.String()
		byShape[shape] = append(byShape[shape], entity)
	}
	signatures := make([]string, 0, len(byShape))
	for shape := range byShape {
		signatures = append(signatures, shape)
	}
	sort.Strings(signatures)
	groups := make([][]T, 0, len(signatures))
	for _, shape := range signatures {
		groups = append(groups, byShape[shape])
	}
	return groups
}

type csvExportPart struct {
	filename string
	write    func(string) error
}

func prepareCSVExportParts[T any](entities []T, properties func(T) map[string]any, infer func([]T) []inferredColumn, write func(string, []T, []inferredColumn, Neo4jCSVExportOptions) error, name string, opts Neo4jCSVExportOptions) ([]csvExportPart, error) {
	groups := csvTypedGroups(entities, properties)
	parts := make([]csvExportPart, 0, len(groups))
	for i, group := range groups {
		columns := infer(group)
		if err := validateExportArrayColumns(columns, group, properties, opts); err != nil {
			return nil, err
		}
		filename := name + ".csv"
		if i > 0 {
			filename = filepath.Join(csvExportPartsDir, fmt.Sprintf("%s-%d.csv", name, i+1))
		}
		parts = append(parts, csvExportPart{filename: filename, write: func(path string) error {
			return write(path, group, columns, opts)
		}})
	}
	return parts, nil
}

func exportTypedCSVEntities(nodes []*storage.Node, edges []*storage.Edge, opts Neo4jCSVExportOptions) error {
	if err := validateExportNodeLabels(nodes, opts); err != nil {
		return err
	}
	// START_ID and END_ID reference only node ID spaces in Neo4j CSV.
	// Check the collected snapshot before opening any output files.
	for _, edge := range edges {
		if storage.IsReservedNodeID(edge.StartNode) || storage.IsReservedNodeID(edge.EndNode) {
			return unsupported(localization.AdminCSVRelationshipEndpoint())
		}
	}
	parts, err := prepareCSVExportParts(nodes, func(n *storage.Node) map[string]any { return n.Properties }, inferNodeColumns, exportNodesCSV, "nodes", opts)
	if err != nil {
		return err
	}
	if len(edges) > 0 {
		edgeParts, err := prepareCSVExportParts(edges, func(e *storage.Edge) map[string]any { return e.Properties }, inferEdgeColumns, exportRelationshipsCSV, "relationships", opts)
		if err != nil {
			return err
		}
		parts = append(parts, edgeParts...)
	}

	dir := filepath.Join(opts.OutputDir, csvExportPartsDir)
	oldParts, err := existingCSVExportParts(dir)
	if err != nil {
		return err
	}
	// The normal package names still hold the first group. Write extra files
	// under temporary names before replacing the published parts directory.
	staleRelationships, err := obsoleteRelationshipsPath(opts.OutputDir, len(edges) == 0)
	if err != nil {
		return err
	}
	var staging string
	var stagedNames []string
	for _, part := range parts {
		path := filepath.Join(opts.OutputDir, part.filename)
		if filepath.Dir(part.filename) == csvExportPartsDir {
			if staging == "" {
				staging, err = os.MkdirTemp(opts.OutputDir, ".nornicdb-csv-parts-*")
				if err != nil {
					return err
				}
				defer os.RemoveAll(staging)
				if err := os.WriteFile(filepath.Join(staging, csvExportPartsMarker), []byte(csvExportPartsFormat), 0o644); err != nil {
					return err
				}
			}
			name := filepath.Base(path)
			path = filepath.Join(staging, name+".part")
			stagedNames = append(stagedNames, name)
		}
		if err := part.write(path); err != nil {
			return err
		}
	}
	for _, name := range stagedNames {
		if err := os.Rename(filepath.Join(staging, name+".part"), filepath.Join(staging, name)); err != nil {
			return err
		}
	}
	for _, name := range oldParts {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	if oldParts != nil {
		if err := os.Remove(dir); err != nil {
			return err
		}
	}
	if staging != "" {
		if err := os.Rename(staging, dir); err != nil {
			return err
		}
	}
	if staleRelationships != "" {
		return os.Remove(staleRelationships)
	}
	return nil
}

func obsoleteRelationshipsPath(outputDir string, empty bool) (string, error) {
	if !empty {
		return "", nil
	}
	path := filepath.Join(outputDir, "relationships.csv")
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("CSV relationship output %q is not a regular file", path)
	}
	return path, nil
}

// Only replace a directory published by this exporter. Reject unexpected files
// before touching any part of the existing package.
func existingCSVExportParts(dir string) ([]string, error) {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("CSV export parts path %q is not a directory", dir)
	}
	markerPath := filepath.Join(dir, csvExportPartsMarker)
	markerInfo, err := os.Lstat(markerPath)
	if err != nil || !markerInfo.Mode().IsRegular() || markerInfo.Size() != int64(len(csvExportPartsFormat)) {
		return nil, fmt.Errorf("CSV export parts directory %q is not owned by the exporter", dir)
	}
	marker, err := os.ReadFile(markerPath)
	if err != nil || string(marker) != csvExportPartsFormat {
		return nil, fmt.Errorf("CSV export parts directory %q is not owned by the exporter", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		prefix, suffix, found := strings.Cut(name, "-")
		indexStr, validSuffix := strings.CutSuffix(suffix, ".csv")
		index, parseErr := strconv.Atoi(indexStr)
		validPart := found && validSuffix && (prefix == "nodes" || prefix == "relationships") && parseErr == nil && index > 1
		if !entry.Type().IsRegular() || (name != csvExportPartsMarker && !validPart) {
			return nil, fmt.Errorf("unexpected file %q in CSV export parts directory %q", name, dir)
		}
		names = append(names, name)
	}
	return names, nil
}
