package search

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/localization"
)

const (
	// rerankMethodOriginal means the candidates keep their original order.
	rerankMethodOriginal = "original"
	// rerankMethodApplied means at least one valid provider result ordered the
	// complete eligible candidate set.
	rerankMethodApplied = "rerank"
)

// rerankOutcome is the one service-owned rerank result consumed by node,
// graph, explicit rerank and their protocol projections.
//
// Completeness contract: when reranking is enabled, the provider input and the
// final output population are the bounded candidates this call submitted.
// The rows hold each eligible candidate from that population at most once,
// up to the requested result limit. A single search submits its TopK prefix
// and is capped there; a ranked continuation submits one window at a time and
// keeps what each one decided (searchDecisions), so its pages cover the whole fused
// prefix without a global rerank.
// Judged candidates come first, in the reranker's order (orderJudgedRows); the
// candidates that a valid subset left out follow in their given order. Scores that are
// alike leave all of them in their given order (rerankScoresAlike). Candidates
// beyond the submitted population are not part of this outcome.
// A candidate that the reranker scored below a minimum (rerankMinimum) has no row. The
// request minimum also governs the rows without a score, and for explicit candidates every
// outcome, through selectEligibleRows. An outcome may therefore be
// empty; that is an authoritative eligibility decision, not a failed search to
// replace with retrieval fallback.
// Invalid or empty provider output returns the bounded prefix in original
// order and reports rerank_failed. Consumers preserve this list order;
// scores are data, not a second ordering contract.
type rerankOutcome struct {
	rows              []rerankedRow
	Method            string
	FallbackTriggered bool
	FallbackReason    SearchFallbackReason
	judged            []judgedHit
	failure           error
	unreachable       bool
}

// rerankedRow is one candidate of an outcome: its position in the candidates, the score it
// was given, and what the reranker said about it, also when the original order was kept.
type rerankedRow struct {
	index   int
	given   float64
	verdict RerankVerdict
}

type rerankRunOptions struct {
	providerLimit int
	// providerChunks is the admitted split of a continuation query. An
	// unsplit search sends its original query.
	providerChunks []string
	resultLimit    int
	minScore       float64
	// explicitCandidates marks candidates that a caller gave (db.rerank), not a
	// search. They are asked to be put in the reranker's order, so its scores are
	// never too much alike for that. And they carry caller scores on the
	// minimum's scale, so minScore applies to an outcome without a reranker's scores,
	// too; search candidates carry fused scores, which a rerank minimum doesn't
	// govern, so without any reranker's score they are returned unfiltered with the reason.
	explicitCandidates bool
}

// rerankBinding is the reranker of one piece of work: one Service.Search, a cursor's start, or
// one pull that needs new hits, each with all its steps. It is complete when it is made, and never
// leaves the service: no options, context or answer carry it, and an open cursor holds none.
type rerankBinding struct {
	reranker       Reranker
	asked, missing bool
}

// bindReranker takes the reranker that the service has now, nil if none is wanted, there or enabled.
// An adapter is foreign code: it is asked without the lock.
func (s *Service) bindReranker(wanted bool) *rerankBinding {
	if !wanted {
		return nil
	}
	s.mu.RLock()
	bound := &rerankBinding{reranker: s.reranker}
	s.mu.RUnlock()
	if bound.reranker == nil || !bound.reranker.Enabled() {
		return nil
	}
	return bound
}

// reachable asks the reranker once, when the first rerank is about to call it. If it can't be
// reached it isn't called, and the outcome is that of a failed call.
func (s *Service) reachable(ctx context.Context, bound *rerankBinding) bool {
	if !bound.asked {
		if bound.asked, bound.missing = true, !bound.reranker.IsAvailable(ctx); bound.missing {
			s.logPrintf("⚠️ Reranking failed (%s): %v", bound.reranker.Name(), "it can't be reached")
		}
	}
	return !bound.missing
}

// judgedHit is what one rerank says about a hit of a search that it scored, also when the
// hit has no row: whoever knows all reranks of the search can then take the best score. A hit
// that was not scored is here only if its own score was below the request minimum.
type judgedHit struct {
	id    string
	score RerankScore
	below bool // a minimum
}

// rerankMinimum is both minimum values: the one that the reranker is configured with, 0 for
// none, and the one of the request, which applies if it is positive. Both are inclusive.
type rerankMinimum struct{ configured, asked float64 }

func (m rerankMinimum) belowConfigured(score float64) bool {
	return m.configured != 0 && score < m.configured
}

func (m rerankMinimum) below(score float64) bool {
	return m.belowConfigured(score) || m.asked > 0 && score < m.asked
}

// orderScore is the score to show for the row's place: the reranker's where its scores
// ordered the rows, else the one the candidate was given.
func (o rerankOutcome) orderScore(row rerankedRow) float64 {
	return rerankOrderScore(o.Method, row.given, row.verdict.Score)
}

// rerankedMethod is the name of a search method after a reranker ordered its results.
func rerankedMethod(method string) string {
	return strings.TrimSuffix(method, "+"+rerankMethodApplied) + "+" + rerankMethodApplied
}

// results is the outcome as RerankCandidates returns it.
func (o rerankOutcome) results(candidates []RerankCandidate) []RerankResult {
	if len(o.rows) == 0 {
		return nil
	}
	results := make([]RerankResult, len(o.rows))
	for position, row := range o.rows {
		candidate, score := candidates[row.index], row.verdict.Score
		results[position] = RerankResult{
			ID: candidate.ID, Content: candidate.Content, OriginalRank: row.index + 1, NewRank: position + 1,
			BiScore: candidate.Score, CrossScore: score.Value, FinalScore: o.orderScore(row),
			Scored: score.Given, Placed: row.verdict.Place > 0,
		}
	}
	return results
}

func rerankOrderScore(method string, given float64, score RerankScore) float64 {
	if method == rerankMethodApplied && score.Given {
		return score.Value
	}
	return given
}

// strongerReason returns the reason to report of two parts of one search. A failure, and
// then a minimum that wasn't applied, is never hidden by a reason that says less; of equal
// ones the first is kept.
func strongerReason(first, second SearchFallbackReason) SearchFallbackReason {
	if fallbackReasonWeight(second) > fallbackReasonWeight(first) {
		return second
	}
	return first
}

// failedReasonWeight is where the reasons of something that failed begin.
const failedReasonWeight = 6

// fallbackReasonWeight orders the reasons: first what failed, because the caller can expect it to
// be different the next time, then what this search never had, then what was merely decided.
// A search that was given no vector can only say that there is no embedder; who asked the
// embedder and got nothing knows better.
func fallbackReasonWeight(reason SearchFallbackReason) int {
	switch reason {
	case SearchFallbackNone:
		return 0
	case SearchFallbackQueryEmbeddingFailed, SearchFallbackHybridSearchFailed:
		return failedReasonWeight + 1
	case SearchFallbackRerankFailed:
		return failedReasonWeight
	case SearchFallbackQueryEmbeddingUnavailable:
		return 5
	case SearchFallbackNoEmbedder:
		return 4
	case SearchFallbackRerankMinScoreNotApplied:
		return 3
	case SearchFallbackRerankNoCandidates:
		return 2
	}
	return 1
}

// runRerank is the single owner of provider invocation, validation, filtering,
// completeness, ordering and truthful outcome reporting. It is an error only if the request was
// cancelled; a provider's own timeout is an outage.
func (s *Service) runRerank(ctx context.Context, bound *rerankBinding, query string, candidates []RerankCandidate, options rerankRunOptions) (outcome rerankOutcome, err error) {
	defer func() { err = ctx.Err() }()
	if bound == nil || len(candidates) == 0 {
		return originalRerankOutcome(candidates, options, SearchFallbackNone), nil
	}
	reranker := bound.reranker
	// The caller providerLimit bounds both provider work and this outcome's
	// caller-visible population: a single search passes its TopK, a ranked
	// continuation passes one window. Bound the canonical population here so
	// validation, subset completion, filtering, fallback and
	// every projection all share that contract. A provider subset can only be
	// completed from the candidates it was eligible to rank.
	if options.providerLimit > 0 && options.providerLimit < len(candidates) {
		candidates = candidates[:options.providerLimit]
	}

	// Only candidates with text are submitted.
	submitted := candidates
	var positions []int // of the submitted ones, nil if that is all
	if slices.ContainsFunc(candidates, func(candidate RerankCandidate) bool { return candidate.Content == "" }) {
		submitted = make([]RerankCandidate, 0, len(candidates))
		positions = make([]int, 0, len(candidates))
		for index, candidate := range candidates {
			if candidate.Content != "" {
				submitted = append(submitted, candidate)
				positions = append(positions, index)
			}
		}
	}
	if len(submitted) == 0 {
		return originalRerankOutcome(candidates, options, SearchFallbackRerankNoCandidates), nil
	}

	if !options.explicitCandidates && !s.reachable(ctx, bound) {
		outcome = originalRerankOutcome(candidates, options, SearchFallbackRerankFailed)
		outcome.unreachable = true
		return outcome, nil
	}

	s.logPrintf("🔄 Reranking %d new candidates (query_len=%d reranker=%s)...", len(submitted), len(query), reranker.Name())
	start := time.Now()
	judged, err := askReranker(ctx, reranker, query, options.providerChunks, submitted)
	if err != nil {
		s.logPrintf("⚠️ Reranking failed (%s): %v", reranker.Name(), err)
		outcome = originalRerankOutcome(candidates, options, SearchFallbackRerankFailed)
		outcome.failure = localizedError(localization.SearchRerankFailed(reranker.Name()), err)
		return outcome, nil
	}
	if len(judged) == 0 {
		// It answered, but judged nothing.
		return originalRerankOutcome(candidates, options, SearchFallbackRerankNoCandidates), nil
	}
	for position := range judged {
		row := &judged[position]
		if positions != nil {
			row.index = positions[row.index]
		}
		row.given = candidates[row.index].Score
	}
	minimum := rerankMinimum{asked: options.minScore}
	if configured, ok := reranker.(RerankMinimum); ok {
		minimum.configured = configured.MinimumScore()
	}
	if outcome = completeRerankOutcome(candidates, judged, minimum, options); outcome.Method == rerankMethodApplied {
		s.logPrintf("✅ Reranking complete: %d results in %v (%s)", len(outcome.rows), time.Since(start), reranker.Name())
	}
	return outcome, nil
}

// askReranker asks the reranker about the candidates and returns the rows it judged, in its
// order. Each query chunk is one question; judgedMerge makes one answer of theirs. If a
// chunk fails the caller falls back for the whole window, never for just part of the query.
func askReranker(ctx context.Context, reranker Reranker, query string, chunks []string, candidates []RerankCandidate) ([]rerankedRow, error) {
	if len(chunks) == 0 {
		chunks = []string{query}
	}
	var merged judgedMerge
	for _, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// PROFILE observes each actual provider invocation, including failed calls.
		queryprofile.Callback(ctx, "rerank provider", "")
		answers, err := reranker.Rerank(ctx, chunk, candidates)
		if err != nil {
			return nil, err
		}
		rows, err := judgedRows(answers, candidates)
		if err != nil {
			return nil, err
		}
		byPlace := orderJudgedRows(rows)
		if len(chunks) == 1 {
			return rows, nil
		}
		merged.add(rows, byPlace, len(candidates))
	}
	return merged.result(), nil
}

// orderJudgedRows puts judged rows into the reranker's order and reports whether places
// decided it. As soon as one row has a place, the reranker gave an order, and places decide:
// rows with one come first. Otherwise the scores do. Equal rows keep their given order.
func orderJudgedRows(rows []rerankedRow) (byPlace bool) {
	byPlace = slices.ContainsFunc(rows, func(row rerankedRow) bool { return row.verdict.Place > 0 })
	slices.SortFunc(rows, func(left, right rerankedRow) int {
		if left.verdict.Place != right.verdict.Place {
			if left.verdict.Place == 0 {
				return 1
			}
			if right.verdict.Place == 0 {
				return -1
			}
			return cmp.Compare(left.verdict.Place, right.verdict.Place)
		}
		if !byPlace || left.verdict.Place == 0 {
			if order := cmp.Compare(right.verdict.Score.Value, left.verdict.Score.Value); order != 0 {
				return order
			}
		}
		return cmp.Compare(left.index, right.index)
	})
	return byPlace
}

// judgedMerge makes one answer of the answers to several query chunks about the same
// candidates. If all of them are scores, a candidate's best score decides. If one of them
// is only an order, its best place in any answer does, for all candidates: the place in an
// answer of scores is the one that follows from them. The best score a reranker really gave
// is kept in both cases.
type judgedMerge struct {
	best    []rerankedRow // by candidate; Place 0: not judged yet
	byPlace bool
}

func (m *judgedMerge) add(rows []rerankedRow, byPlace bool, candidates int) {
	if m.best == nil {
		m.best = make([]rerankedRow, candidates)
	}
	m.byPlace = m.byPlace || byPlace
	for position, row := range rows {
		best := &m.best[row.index]
		best.index = row.index
		best.verdict.Score = best.verdict.Score.Better(row.verdict.Score)
		best.verdict.Place = bestChunkRank(best.verdict.Place, position+1)
	}
}

func (m *judgedMerge) result() []rerankedRow {
	rows := m.best[:0]
	for _, row := range m.best {
		if row.verdict.Place == 0 {
			continue
		}
		if !m.byPlace {
			row.verdict.Place = 0
		}
		rows = append(rows, row)
	}
	orderJudgedRows(rows)
	return rows
}

// completeRerankOutcome makes the outcome of the rows that the reranker judged, in its order.
func completeRerankOutcome(candidates []RerankCandidate, judged []rerankedRow, minimum rerankMinimum, options rerankRunOptions) rerankOutcome {
	var localSeen [128]bool
	seen := localSeen[:min(len(candidates), len(localSeen))]
	if len(candidates) > len(localSeen) {
		seen = make([]bool, len(candidates))
	}
	outcome := rerankOutcome{Method: rerankMethodApplied}
	if !options.explicitCandidates {
		given := 0
		for _, row := range judged {
			if row.verdict.Score.Given {
				given++
			}
		}
		outcome.judged = make([]judgedHit, 0, given)
	}
	rows := judged[:0]
	scores, places, cut := 0, false, false
	var lowest, highest float64
	for _, row := range judged {
		seen[row.index] = true
		below := false
		if score := row.verdict.Score; score.Given {
			below = minimum.below(score.Value)
			if !options.explicitCandidates {
				outcome.judged = append(outcome.judged, judgedHit{candidates[row.index].ID, score, below})
			}
			if minimum.belowConfigured(score.Value) {
				cut = true
				continue
			}
			if scores == 0 {
				lowest, highest = score.Value, score.Value
			}
			lowest, highest = math.Min(lowest, score.Value), math.Max(highest, score.Value)
			scores++
		}
		places = places || row.verdict.Place > 0
		if !below {
			rows = append(rows, row)
		}
	}
	// Scores alike decide only which order a search uses. An order that the reranker gave
	// is an order however close the scores are, and so is one after the configured minimum
	// left candidates out: that is a meaningful decision of its own.
	keepOrder := !options.explicitCandidates && !places && !cut && rerankScoresAlike(scores, lowest, highest)
	for index, candidate := range candidates {
		if !seen[index] {
			rows = append(rows, rerankedRow{index: index, given: candidate.Score})
		}
	}
	if keepOrder {
		slices.SortFunc(rows, func(left, right rerankedRow) int { return cmp.Compare(left.index, right.index) })
		outcome.Method, outcome.FallbackReason = rerankMethodOriginal, SearchFallbackRerankScoresFlat
	}
	if scores == 0 && !cut && !options.explicitCandidates && options.minScore > 0 {
		// The reranker gave only an order: there is no score to compare.
		options.minScore = 0
		outcome.FallbackReason = SearchFallbackRerankMinScoreNotApplied
	}
	outcome.FallbackTriggered = outcome.FallbackReason != SearchFallbackNone
	outcome.selectEligibleRows(rows, candidates, options)
	return outcome
}

// originalRerankOutcome keeps the candidates' order and scores. Without rerank
// output only explicit candidates are subject to the request minimum.
func originalRerankOutcome(candidates []RerankCandidate, options rerankRunOptions, reason SearchFallbackReason) rerankOutcome {
	if !options.explicitCandidates {
		options.minScore = 0
	}
	count := len(candidates)
	if options.minScore <= 0 && options.resultLimit > 0 && count > options.resultLimit {
		// Without a minimum no row past the limit can be selected.
		count = options.resultLimit
	}
	rows := make([]rerankedRow, count)
	for index := range rows {
		rows[index] = rerankedRow{index: index, given: candidates[index].Score}
	}
	outcome := rerankOutcome{Method: rerankMethodOriginal, FallbackTriggered: reason != SearchFallbackNone, FallbackReason: reason}
	outcome.selectEligibleRows(rows, candidates, options)
	return outcome
}

// selectEligibleRows compares the rows without a reranker's score, by their own, with the
// request minimum (a row that a scored answer left out, or an explicit candidate), and applies
// the result limit to the rows that are left. Scored rows below a minimum are already out.
func (o *rerankOutcome) selectEligibleRows(rows []rerankedRow, candidates []RerankCandidate, options rerankRunOptions) {
	own := rerankMinimum{asked: options.minScore}
	o.rows = rows[:0]
	for _, row := range rows {
		if !row.verdict.Score.Given && own.below(row.given) {
			if !options.explicitCandidates {
				o.judged = append(o.judged, judgedHit{id: candidates[row.index].ID, below: true})
			}
		} else if options.resultLimit <= 0 || len(o.rows) < options.resultLimit {
			o.rows = append(o.rows, row)
		}
	}
}

// judgedRows is the single acceptance boundary for every reranker, and returns the rows it
// judged. A reranker may answer about a unique subset, but every answer must identify
// exactly one input candidate and the whole batch must be valid or none applies.
func judgedRows(answers []RerankAnswer, candidates []RerankCandidate) ([]rerankedRow, error) {
	if len(answers) == 0 {
		return nil, invalidRerankAnswer()
	}
	var localSeen [128]bool
	seen := localSeen[:min(len(candidates), len(localSeen))]
	if len(candidates) > len(localSeen) {
		seen = make([]bool, len(candidates))
	}
	rows := make([]rerankedRow, 0, len(answers))
	var byID map[string]int
	for _, answer := range answers {
		index := answer.OriginalRank - 1
		if answer.OriginalRank == 0 {
			// A reranker may omit OriginalRank; its ID then has to name exactly one candidate.
			if byID == nil {
				byID = make(map[string]int, len(candidates))
				for at, candidate := range candidates {
					if _, twice := byID[candidate.ID]; twice {
						at = -1
					}
					byID[candidate.ID] = at
				}
			}
			var named bool
			if index, named = byID[answer.ID]; !named {
				index = -1
			}
		}
		if index < 0 || index >= len(candidates) || candidates[index].ID != answer.ID || seen[index] {
			return nil, invalidRerankAnswer()
		}
		seen[index] = true
		if !answer.Verdict.Score.Given {
			answer.Verdict.Score = RerankScore{} // whatever stands in it
		}
		score := answer.Verdict.Score
		if score.Given && (math.IsNaN(score.Value) || math.IsInf(score.Value, 0)) || answer.Verdict.Place < 0 {
			return nil, invalidRerankAnswer()
		}
		if answer.Verdict.Judged() {
			rows = append(rows, rerankedRow{index: index, verdict: answer.Verdict})
		}
	}
	return rows, nil
}

func invalidRerankAnswer() error {
	return localizedError(localization.SearchRerankResponseUnrecognized(), nil)
}
