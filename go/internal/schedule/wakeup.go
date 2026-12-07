package schedule

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

type Entry struct{ Name, Label, Expression string }
type Run struct {
	At          time.Time
	Name, Label string
}

func NextWakeup(entries []Entry, reference time.Time, fallback time.Duration) Run {
	var next Run
	for _, entry := range entries {
		if run, ok := nextRun(entry, reference); ok && (next.At.IsZero() || run.At.Before(next.At)) {
			next = run
		}
	}
	if next.At.IsZero() {
		next.At = reference.Add(fallback)
	}
	return next
}

func Summary(entries []Entry, reference time.Time, limit int) []Run {
	runs := make([]Run, 0, len(entries))
	for _, entry := range entries {
		if run, ok := nextRun(entry, reference); ok {
			runs = append(runs, run)
		}
	}
	sort.SliceStable(runs, func(i, j int) bool { return runs[i].At.Before(runs[j].At) })
	return runs[:min(max(0, limit), len(runs))]
}

func nextRun(entry Entry, at time.Time) (Run, bool) {
	c, err := Parse(entry.Expression)
	if err != nil {
		return Run{}, false
	}
	next, ok := c.Next(at)
	return Run{next, entry.Name, entry.Label}, ok
}

func (r Run) Render(reference time.Time) string {
	return fmt.Sprintf("%s %s (%s)", Human(r.At, reference), r.Name, strings.TrimPrefix(r.Label, "guerite."))
}
func Human(at, reference time.Time) string {
	at = at.In(reference.Location())
	date := at.Format(time.DateOnly)
	switch date {
	case reference.Format(time.DateOnly):
		date = "today"
	case reference.AddDate(0, 0, 1).Format(time.DateOnly):
		date = "tomorrow"
	}
	return date + " " + at.Format("15:04")
}

type Prune struct {
	last    time.Time
	invalid bool
}

func (p *Prune) cron(expr string) (Cron, bool, error) {
	expr = strings.TrimSpace(expr)
	if len(expr) >= 2 && expr[0] == '[' && expr[len(expr)-1] == ']' {
		expr = strings.TrimSpace(expr[1 : len(expr)-1])
	}
	if len(expr) > 0 && (expr[0] == '\'' || expr[0] == '"') && expr[0] == expr[len(expr)-1] {
		if len(expr) == 1 {
			expr = ""
		} else {
			expr = strings.TrimSpace(expr[1 : len(expr)-1])
		}
	}
	if p.invalid || expr == "" {
		return Cron{}, false, nil
	}
	c, err := Parse(expr)
	if err != nil {
		p.invalid = true
		return Cron{}, false, err
	}
	return c, true, nil
}

func (p *Prune) Due(expr string, at time.Time) (bool, error) {
	c, ok, err := p.cron(expr)
	if !ok || !c.Match(at) {
		return false, err
	}
	wall := wallClock(at).Truncate(c.precision)
	if wall.Equal(p.last) {
		return false, nil
	}
	p.last = wall
	return true, nil
}
func (p *Prune) Next(expr string, at time.Time) (time.Time, error) {
	c, ok, err := p.cron(expr)
	if !ok {
		return time.Time{}, err
	}
	next, _ := c.Next(at)
	return next, nil
}
