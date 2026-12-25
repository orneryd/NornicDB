package saga

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"os"
	"testing"
)

func TestClarifyLexical(t *testing.T) {
	root := os.Getenv("SAGA_CLARIFY_DATA")
	if root == "" {
		t.Skip()
	}
	raw, e := os.ReadFile(root + "/texts.json")
	if e != nil {
		t.Fatal(e)
	}
	var texts []string
	if e = json.Unmarshal(raw, &texts); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"train", "dev", "test"} {
		in, e := os.Open(root + "/" + name + ".jsonl")
		if e != nil {
			t.Fatal(e)
		}
		defer in.Close()
		out, e := os.Create(root + "/" + name + ".bin")
		if e != nil {
			t.Fatal(e)
		}
		defer out.Close()
		dec := json.NewDecoder(in)
		for {
			var r struct {
				Reply   int
				Options []int
			}
			if e = dec.Decode(&r); e == io.EOF {
				break
			} else if e != nil {
				t.Fatal(e)
			}
			opts := make([]string, len(r.Options))
			for i, j := range r.Options {
				opts[i] = texts[j]
			}
			q := texts[r.Reply]
			for _, v := range lexicalChoiceFeatures(q, opts) {
				blocked := 0.
				if uncertainReply.MatchString(q) {
					blocked = 1
				}
				if e = binary.Write(out, binary.LittleEndian, append(v, blocked)); e != nil {
					t.Fatal(e)
				}
			}
		}
	}
}

func TestClarifyFeatures(t *testing.T) {
	root := os.Getenv("SAGA_CLARIFY_TRAIN")
	if root == "" {
		t.Skip()
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	raw, e := os.ReadFile(root + "/texts.json")
	if e != nil {
		t.Fatal(e)
	}
	var texts []string
	if e = json.Unmarshal(raw, &texts); e != nil {
		t.Fatal(e)
	}
	out, e := os.Create(root + "/pooled.bin")
	if e != nil {
		t.Fatal(e)
	}
	defer out.Close()
	for i, s := range texts {
		x, e := g.model.pooledText(t.Context(), s)
		if e != nil {
			t.Fatal(i, e)
		}
		d := float32(math.Sqrt(max(magnitude(x), 1e-16)))
		for j := range x {
			x[j] /= d
		}
		if e = binary.Write(out, binary.LittleEndian, x); e != nil {
			t.Fatal(e)
		}
		if i%1000 == 0 {
			t.Log(i, len(texts))
		}
	}
}
