// Package typedrow binds Cypher result columns to Go struct fields.
// Callers provide their existing name folding and value conversion policies.
package typedrow

import (
	"reflect"
	"strings"
)

// FieldName returns the Cypher tag, JSON tag without options, or folded Go name.
// For example, a json tag of "originId,omitempty" binds the column originId.
func FieldName(field reflect.StructField, fold func(string) string) string {
	name := field.Tag.Get("cypher")
	if name == "" {
		name, _, _ = strings.Cut(field.Tag.Get("json"), ",")
	}
	if name == "" || name == "-" {
		return fold(field.Name)
	}
	return name
}

// Project assigns columns to a struct and returns the failing column on error.
// A tag such as "a.originId" distinguishes two sources in a join. An unqualified
// "originId" tag continues to accept a single qualified property.
func Project(dest reflect.Value, columns []string, values []any, fold func(string) string, assign func(reflect.Value, any) error) (string, error) {
	typ := dest.Type()
	// Small projections can match the few tag names directly. Use a map
	// for wider structs to bound the cost per returned column.
	var local [8]string
	var fields map[string]int
	n := typ.NumField()
	if n > len(local) {
		fields = make(map[string]int, n)
	}
	for i := 0; i < n; i++ {
		name := FieldName(typ.Field(i), fold)
		if fields == nil {
			local[i] = name
		} else {
			fields[name] = i
		}
	}
	lookup := func(name string) (int, bool) {
		if fields != nil {
			i, ok := fields[name]
			return i, ok
		}
		// Preserve the previous last-tag-wins behavior for duplicate names.
		for j := n - 1; j >= 0; j-- {
			if local[j] == name {
				return j, true
			}
		}
		return 0, false
	}
	for i, column := range columns {
		if i >= len(values) {
			break
		}
		idx, ok := lookup(column)
		if !ok {
			name := column
			if dot := strings.LastIndexByte(column, '.'); dot >= 0 {
				name = column[dot+1:]
				idx, ok = lookup(name)
			}
			if !ok {
				idx, ok = lookup(fold(name))
			}
		}
		if !ok {
			continue
		}
		field := dest.Field(idx)
		if !field.CanSet() {
			continue
		}
		if err := assign(field, values[i]); err != nil {
			return column, err
		}
	}
	return "", nil
}
