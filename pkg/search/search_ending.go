package search

// RankedPage is what one asking of the indexes gives for an answer.
type RankedPage struct {
	// Hits is how many hits it names, the best first, and Page how many of them the
	// answer needs.
	Hits, Page int
	// More is whether others match that it does not name.
	More bool
}

// AnswerHits is the end of every search that reads its hits after ranking them. rank asks
// the indexes, and is asked again when hits have fallen away and the page is not full. read
// reads the hits from start to end of that ranking, and reports how many the answer keeps
// and how many the next ranking would not name again.
func AnswerHits(rank func(attempt int) (RankedPage, error), read func(start, end int) (kept, gone int, err error)) error {
	for attempt := range MaxRankings {
		ranked, err := rank(attempt)
		if err != nil {
			return err
		}
		kept, gone := 0, 0
		for start := 0; start < ranked.Hits && kept < ranked.Page; {
			end := min(start+ranked.Page-kept, ranked.Hits)
			more, lost, err := read(start, end)
			if err != nil {
				return err
			}
			start, kept, gone = end, kept+more, gone+lost
		}
		if kept >= ranked.Page || gone == 0 || !ranked.More {
			return nil
		}
	}
	return nil
}
