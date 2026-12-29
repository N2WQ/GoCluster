// File role: paired CW error and confusion counts. Raw totals allow combining
// windows without averaging percentages with different denominators.
package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type cwReport struct {
	ModelPolicy                                                      string
	MaxWeatherAgeSeconds                                             int64
	HourUTC                                                          time.Time
	Fold                                                             int
	ConfigSHA256, SpotsSHA256, WeatherSHA256                         string
	Rows, MissingIdentity, Aliases, Trained, CWTrained, SkippedTrain int
	Targets, InvalidTargets, Cold, Residuals                         int
	LastOffsetDB                                                     float64
	Labels                                                           [shownClassCount]string
	Total                                                            cwPair
	Groups                                                           map[string]*cwPair
}
type cwEstimate struct {
	class int
	db    float64
	valid bool
}
type cwPair struct {
	Count, PairedDB, PairedClasses int
	Current, Candidate             cwMetrics
}
type cwMetrics struct {
	AvailableDB, Correct, Medium, MediumAsHigh, PredictedHigh, High, HighCorrect, MissedHigh int
	AbsoluteDBSum, SignedDBSum, OrdinalSum                                                   float64
	Confusion                                                                                [trueClassCount][shownClassCount]int
}

func (p *cwPair) add(actual int, db float64, current, next cwEstimate) {
	p.Count++
	pairedDB := current.valid && next.valid
	pairedClasses := current.class != clsIdxBlank && next.class != clsIdxBlank
	if pairedDB {
		p.PairedDB++
	}
	if pairedClasses {
		p.PairedClasses++
	}
	record := func(m *cwMetrics, v cwEstimate) {
		m.Confusion[actual][v.class]++
		if v.valid {
			m.AvailableDB++
		}
		if pairedDB {
			m.AbsoluteDBSum += math.Abs(v.db - db)
			m.SignedDBSum += v.db - db
		}
		if pairedClasses {
			m.OrdinalSum += math.Abs(float64(v.class - actual))
		}
		if actual == v.class {
			m.Correct++
		}
		if actual == clsIdxMedium {
			m.Medium++
			if v.class == clsIdxHigh {
				m.MediumAsHigh++
			}
		}
		if v.class == clsIdxHigh {
			m.PredictedHigh++
		}
		if actual == clsIdxHigh {
			m.High++
			if v.class == clsIdxHigh {
				m.HighCorrect++
			} else if v.class != clsIdxBlank {
				m.MissedHigh++
			}
		}
	}
	record(&p.Current, current)
	record(&p.Candidate, next)
}

func cwRate(a, b int) string {
	if b == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.2f%% (%d/%d)", 100*float64(a)/float64(b), a, b)
}
func cwMean(sum float64, n int) string {
	if n == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.3f", sum/float64(n))
}

func (p *cwPair) table(title string, b *strings.Builder) {
	x, y := p.Current, p.Candidate
	fmt.Fprintf(b, "\n## %s (%d reports)\n\n| Metric | Current | CW candidate |\n|---|---:|---:|\n", title, p.Count)
	row := func(name, a, c string) { fmt.Fprintf(b, "| %s | %s | %s |\n", name, a, c) }
	row("Absolute error in dB (lower)", cwMean(x.AbsoluteDBSum, p.PairedDB), cwMean(y.AbsoluteDBSum, p.PairedDB))
	row("Signed error in dB (positive is high)", cwMean(x.SignedDBSum, p.PairedDB), cwMean(y.SignedDBSum, p.PairedDB))
	row("Correct class (higher)", cwRate(x.Correct, p.Count), cwRate(y.Correct, p.Count))
	row("MEDIUM called HIGH (lower)", cwRate(x.MediumAsHigh, x.Medium), cwRate(y.MediumAsHigh, y.Medium))
	row("HIGH predictions correct (higher)", cwRate(x.HighCorrect, x.PredictedHigh), cwRate(y.HighCorrect, y.PredictedHigh))
	row("Actual HIGH called weaker (lower)", cwRate(x.MissedHigh, x.High), cwRate(y.MissedHigh, y.High))
	row("Class steps off (lower)", cwMean(x.OrdinalSum, p.PairedClasses), cwMean(y.OrdinalSum, p.PairedClasses))
	row("dB coverage", cwRate(x.AvailableDB, p.Count), cwRate(y.AvailableDB, p.Count))
	fmt.Fprintf(b, "\nPaired estimates for dB error %d, for class distance %d.\n", p.PairedDB, p.PairedClasses)
}

func (r *cwReport) write(dir string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# CW replay for %s UTC, fold %d of 0–4\n\nDecoded non-beacon CW only. No inference about unheard signals. The two methods use the same held-out receivers.\n\nTargets %d, invalid grids %d, cold weather %d, training aliases removed %d, missing receiver identities %d.\n", r.HourUTC.Add(40*time.Minute).Format("2006-01-02 15:04")+"–"+r.HourUTC.Add(50*time.Minute).Format("15:04"), r.Fold, r.Targets, r.InvalidTargets, r.Cold, r.Aliases, r.MissingIdentity)
	fmt.Fprintf(&b, "\nOldest weather used was %d seconds old.\n", r.MaxWeatherAgeSeconds)
	fmt.Fprintf(&b, "\nModel selection — %s\n", r.ModelPolicy)
	r.Total.table("All scored CW", &b)
	keys := make([]string, 0, len(r.Groups))
	for k := range r.Groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		r.Groups[k].table(k, &b)
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	// Create a unique directory so a failed run cannot reuse an old result.
	out, err := os.MkdirTemp(dir, "cw-"+r.HourUTC.Format("20060102-15")+"-")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "comparison.json"), data, 0644); err != nil {
		return err
	}
	path := filepath.Join(out, "comparison.md")
	if err := os.WriteFile(path, []byte(b.String()), 0644); err != nil {
		return err
	}
	fmt.Println(path)
	return nil
}
