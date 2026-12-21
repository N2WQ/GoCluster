// File role: The scorer's own call similarity: plain Levenshtein distance and
// substring containment.
// Crawler notes: Deliberately independent of spot.CallDistance (Morse/Baudot
// weighted) so the truth oracle does not share the scored method's notion of
// similarity.
// Related tests: cmd/callcorr_truth/label_test.go.
package main

import "strings"

// callSimilarity returns the plain Levenshtein distance between a and b and
// whether one strictly contains the other.
func callSimilarity(a, b string) (int, bool) {
	contains := a != b && a != "" && b != "" && (strings.Contains(a, b) || strings.Contains(b, a))
	return levenshtein(a, b), contains
}

func levenshtein(a, b string) int {
	if a == b {
		return 0
	}
	ra, rb := []rune(a), []rune(b)
	if len(ra) == 0 {
		return len(rb)
	}
	if len(rb) == 0 {
		return len(ra)
	}
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}
