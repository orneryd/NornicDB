package arithmetic

import (
	"os"
	"testing"
)

func TestCompiledLeanArithmetic(t *testing.T) {
	path := os.Getenv("SAGA_ARITHMETIC_LIBRARY")
	if path == "" {
		t.Skip("set SAGA_ARITHMETIC_LIBRARY to the compiled Lean library")
	}
	engine, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		text, want string
	}{
		{"What is 2 plus 2?", "4"},
		{"2 + 3 * (4 - 7)", "-7"},
		{"999999999999999999999999 + 1", "1000000000000000000000000"},
	} {
		t.Run(test.text, func(t *testing.T) {
			t.Parallel()
			for range 10 {
				got, handled, err := engine.Answer(test.text)
				if !handled || err != nil || got != test.want {
					t.Fatalf("got %q, handled=%t, error=%v; want %q", got, handled, err, test.want)
				}
			}
		})
	}
	if _, handled, err := engine.Answer("2 / 0"); !handled || err == nil {
		t.Fatal("unsupported division must be rejected")
	}
	if _, handled, err := engine.Answer("What state is Velmora in right now?"); handled || err != nil {
		t.Fatal("a database question must not enter arithmetic")
	}
}
