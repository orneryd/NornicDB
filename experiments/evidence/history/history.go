// Package history is an append-only, single-writer research example using
// embedded NornicDB. Its times are application ticks, independent of MVCC.
package history

import (
	"context"
	"fmt"
	"slices"
	"strings"

	nd "github.com/orneryd/nornicdb/pkg/nornicdb"
)

// Version describes one report about a claim. A new version supersedes older
// versions only within [Start, Stop). Recorded is the ingest sequence assigned
// by the writer. Use Stance "support", "dispute" or "withdraw".
type Version struct {
	Claim    string `cypher:"claim"`
	Report   string `cypher:"report"`
	Origin   string `cypher:"origin"`
	Stance   string `cypher:"stance"`
	Start    int64  `cypher:"vstart"`
	Stop     int64  `cypher:"vstop"`
	Recorded int64  `cypher:"recorded"`
}

func (v Version) validate() error {
	if strings.TrimSpace(v.Claim) == "" || strings.TrimSpace(v.Report) == "" || v.Start >= v.Stop || strings.TrimSpace(v.Origin) != v.Origin {
		return fmt.Errorf("invalid report key, origin or interval")
	}
	switch v.Stance {
	case "support", "dispute", "withdraw":
		return nil
	default:
		return fmt.Errorf("invalid stance %q", v.Stance)
	}
}

// Append records a version as a single Cypher statement. Replaying the exact
// same version is idempotent. Use a dedicated database and one sequencer.
// Example: Append(ctx, db, Version{"alarm","r1","a","support",1,30,1}).
func Append(ctx context.Context, db *nd.DB, v Version) error {
	if err := v.validate(); err != nil {
		return err
	}
	_, err := db.ExecuteCypher(ctx, `MERGE (:EvidenceRevision {claimId:$c, reportId:$r, originId:$o, stance:$s, vstart:$a, vstop:$b, recorded:$t})`,
		map[string]any{"c": v.Claim, "r": v.Report, "o": v.Origin, "s": v.Stance, "a": v.Start, "b": v.Stop, "t": v.Recorded})
	return err
}

// At returns the active reports for claim, effective at valid and known by
// cutoff, sorted by report ID. Example: At(ctx, db, "alarm", 10, 2).
// Conflicting latest records for a report fail the entire read.
func At(ctx context.Context, db *nd.DB, claim string, valid, cutoff int64) ([]Version, error) {
	if strings.TrimSpace(claim) == "" {
		return nil, fmt.Errorf("empty claim")
	}
	r, err := nd.ExecuteCypherTyped[Version](db, ctx, `MATCH (n:EvidenceRevision)
 WHERE n.claimId=$c AND n.vstart <= $v AND $v < n.vstop AND n.recorded <= $t
 RETURN n.claimId AS claim, n.reportId AS report, n.originId AS origin, n.stance AS stance,
 n.vstart AS vstart,n.vstop AS vstop,n.recorded AS recorded`, map[string]any{"c": claim, "v": valid, "t": cutoff})
	if err != nil {
		return nil, err
	}
	latest := make(map[string]Version)
	conflicts := make(map[string]bool)
	for _, v := range r.Rows {
		if e := v.validate(); e != nil {
			return nil, e
		}
		prev, ok := latest[v.Report]
		if !ok || prev.Recorded < v.Recorded {
			latest[v.Report] = v
			delete(conflicts, v.Report)
		} else if prev.Recorded == v.Recorded && prev != v {
			conflicts[v.Report] = true
		}
	}
	if len(conflicts) > 0 {
		return nil, fmt.Errorf("ambiguous latest revision for %d reports", len(conflicts))
	}
	var out []Version
	for _, v := range latest {
		if v.Stance != "withdraw" {
			out = append(out, v)
		}
	}
	slices.SortFunc(out, func(a, b Version) int { return strings.Compare(a.Report, b.Report) })
	return out, nil
}
