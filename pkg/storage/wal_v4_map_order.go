package storage

import (
	"bytes"
	"slices"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// orderV4EntityMaps works on newly encoded, owned MessagePack only. The WAL
// header stores a decimal checksum, so differing map order can change whether
// an otherwise identical record fits. SetSortMapKeys misses typed maps (such
// as named embeddings) and custom property encoders. Sort their encoded pairs
// without changing scalar widths, timestamps, extensions or list order.
// Live replication and normal writes never need this migration pass.
func orderV4EntityMaps(wire []byte, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return orderWireMaps(wire, true)
}

func orderWireMaps(wire []byte, structRoot bool) ([]byte, error) {
	// Bound collection lengths and depth before allocating any sort scratch.
	if err := validateMessagePackValue(wire, 2*maxTransportPropertyDepth+16); err != nil {
		return nil, err
	}
	reader := bytes.NewReader(wire)
	dec := msgpack.NewDecoder(reader)
	offset := func() int { return len(wire) - reader.Len() }
	var scratch []byte
	var visit func(bool) error
	visit = func(structFields bool) error {
		raw := wire[offset():]
		code := raw[0]
		switch {
		case msgpcode.IsFixedArray(code) || code == msgpcode.Array16 || code == msgpcode.Array32:
			count, err := dec.DecodeArrayLen()
			if err != nil {
				return err
			}
			for range count {
				if err := visit(structFields); err != nil {
					return err
				}
			}
			return nil
		case msgpcode.IsFixedMap(code) || code == msgpcode.Map16 || code == msgpcode.Map32:
			count, err := dec.DecodeMapLen()
			if err != nil {
				return err
			}
			// Transport structs already emit their fields in declaration order.
			// Preserve that order through the semantic transaction's Changes
			// and Node/Edge images, including for interrupted older upgrades.
			if structFields {
				for range count {
					name, err := dec.DecodeString()
					if err != nil {
						return err
					}
					if err := visit(name == "Changes" || name == "Node" || name == "Edge"); err != nil {
						return err
					}
				}
				return nil
			}
			if count < 2 {
				for range count * 2 {
					if err := visit(false); err != nil {
						return err
					}
				}
				return nil
			}
			start := offset()
			// Track offsets instead of keeping two slices per entry, so large
			// dictionaries use three integers and no GC pointers per pair.
			type pair struct{ key, value, end int }
			pairs := make([]pair, count)
			for i := range pairs {
				key := offset()
				if err := visit(false); err != nil {
					return err
				}
				value := offset()
				if err := visit(false); err != nil {
					return err
				}
				pairs[i] = pair{key, value, offset()}
			}
			compare := func(a, b pair) int {
				return bytes.Compare(wire[a.key:a.value], wire[b.key:b.value])
			}
			slices.SortFunc(pairs, compare)
			scratch = slices.Grow(scratch[:0], offset()-start)
			for i, p := range pairs {
				if i > 0 && compare(pairs[i-1], p) == 0 {
					return ErrInvalidData
				}
				scratch = append(scratch, wire[p.key:p.end]...)
			}
			copy(wire[start:], scratch)
			return nil
		default:
			return skipUnselectedProperty(dec, reader, raw)
		}
	}
	if err := visit(structRoot); err != nil {
		return nil, err
	}
	return wire, nil
}
