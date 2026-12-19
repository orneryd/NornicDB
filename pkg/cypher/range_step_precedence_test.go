package cypher

import "testing"

func TestN152313RangeStepPrecedence(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, tc := range []struct{ args, code string }{
			{"null,8,0", "ArgumentError"}, {"2,null,0", "ArgumentError"},
			{"null,8,1", "TypeError"}, {"2,null,1", "TypeError"},
		} {
			for _, q := range []string{"RETURN range(" + tc.args + ")", "UNWIND range(" + tc.args + ") AS x RETURN x"} {
				_, err := e.Execute(ctx, q, nil)
				requireErrorStatus(t, err, "Neo.ClientError.Statement."+tc.code, q)
			}
		}
	})
}
