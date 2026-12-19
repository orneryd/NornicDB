package config

import (
	"bytes"
	"io"
	"log/slog"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Older configuration files can contain unrelated settings. Keep loading the
// supported fields and point operators at ignored keys without logging the
// decoder's raw text, which can include secrets in either keys or values.
func decodeConfigYAML(data []byte, cfg *YAMLConfig) error {
	defaults := *cfg
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	err := dec.Decode(cfg)
	if err == io.EOF {
		return nil
	}
	fields, ok := err.(*yaml.TypeError)
	if !ok {
		return err
	}
	// Separate unknown fields from real type errors using the same schema.
	// A fresh target avoids reusing a partly decoded mapping or slice.
	*cfg = defaults
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return err
	}
	var lines []int
	for _, diagnostic := range fields.Errors {
		prefix, _, _ := strings.Cut(diagnostic, ":")
		if line, err := strconv.Atoi(strings.TrimPrefix(prefix, "line ")); err == nil {
			lines = append(lines, line)
		}
	}
	slog.Warn("Ignoring unknown YAML configuration settings", "lines", lines)
	return nil
}
