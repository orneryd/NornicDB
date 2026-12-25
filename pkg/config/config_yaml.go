package config

import (
	"bytes"
	"fmt"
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
	// A previous guide showed an unsupported root-level encryption block.
	// Letting the unknown-field fallback discard it can create a plaintext
	// store when the operator explicitly asked for encryption. Inspect only
	// key nodes; neither the diagnostic nor the warning may print credentials.
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return err
	}
	if len(document.Content) > 0 {
		seen := make(map[*yaml.Node]bool)
		var encryptionLine func(*yaml.Node) int
		encryptionLine = func(node *yaml.Node) int {
			if node == nil || seen[node] {
				return 0
			}
			seen[node] = true
			switch node.Kind {
			case yaml.AliasNode:
				return encryptionLine(node.Alias)
			case yaml.SequenceNode:
				for _, entry := range node.Content {
					if line := encryptionLine(entry); line != 0 {
						return line
					}
				}
			case yaml.MappingNode:
				for index := 0; index+1 < len(node.Content); index += 2 {
					key := node.Content[index]
					if strings.EqualFold(strings.TrimSpace(key.Value), "encryption") {
						return key.Line
					}
				}
				for index := 0; index+1 < len(node.Content); index += 2 {
					if node.Content[index].Value == "<<" {
						if line := encryptionLine(node.Content[index+1]); line != 0 {
							return line
						}
					}
				}
			}
			return 0
		}
		if line := encryptionLine(document.Content[0]); line != 0 {
			return fmt.Errorf("unsupported top-level encryption setting at line %d: use database.encryption and supply the database key or password separately", line)
		}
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
