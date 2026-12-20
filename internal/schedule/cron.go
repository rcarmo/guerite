// Package schedule evaluates the calendar rules of the Python monitor.
package schedule

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // cron rules work in images without zoneinfo installed
)

type field struct {
	values []int
	all    bool
}

func (f field) has(x int) bool {
	for _, v := range f.values {
		if v == x {
			return true
		}
	}
	return false
}

type weekly struct{ day, nth int }

// Cron uses croniter order: minute hour day month weekday [second [year]].
type Cron struct {
	minute, hour, dom, month, dow, second, year field
	lastDay                                     bool
	weekdays                                    []int // day-of-month W suffixes
	nth                                         []weekly
	precision                                   time.Duration
}

var aliases = map[string]string{
	"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@midnight": "0 0 * * *",
	"@weekly": "0 0 * * 0", "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *",
}
var months = []string{"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}
var weekdays = []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}

func Parse(expr string) (Cron, error) {
	var c Cron
	expr = strings.ToLower(strings.TrimSpace(expr))
	if translated, ok := aliases[expr]; ok {
		expr = translated
	}
	parts := strings.Fields(expr)
	if len(parts) < 5 || len(parts) > 7 {
		return c, fmt.Errorf("invalid cron field count")
	}
	c.precision = time.Minute
	if len(parts) == 5 {
		parts = append(parts, "0")
	} else {
		c.precision = time.Second
	}
	if len(parts) == 6 {
		parts = append(parts, "*")
	}
	for _, index := range []int{2, 4} {
		if strings.Contains(parts[index], "?") && parts[index] != "?" {
			return c, fmt.Errorf("question mark must be the whole day field")
		}
	}
	if strings.Contains(parts[2], "w") && strings.Contains(parts[2], ",") {
		return c, fmt.Errorf("nearest weekday requires a single day")
	}
	for i, spec := range []struct {
		field     *field
		low, high int
		words     []string
	}{
		{&c.minute, 0, 59, nil}, {&c.hour, 0, 23, nil}, {&c.dom, 1, 31, nil}, {&c.month, 1, 12, months}, {&c.dow, 0, 7, weekdays}, {&c.second, 0, 59, nil}, {&c.year, 1970, 2099, nil},
	} {
		var ordinary []string
		for _, term := range strings.Split(parts[i], ",") {
			switch {
			case (i == 2 || i == 4) && term == "?":
				ordinary = append(ordinary, "*")
			case i == 2 && term == "l":
				c.lastDay = true
			case i == 2 && strings.HasSuffix(term, "w"):
				day, err := number(strings.TrimSuffix(term, "w"), 1, 31, nil)
				if err != nil {
					return c, err
				}
				c.weekdays = append(c.weekdays, day)
			case i == 4 && strings.HasPrefix(term, "l"):
				day, err := number(term[1:], 0, 7, nil)
				if err != nil {
					return c, err
				}
				c.nth = append(c.nth, weekly{day % 7, -1})
			case i == 4 && strings.Contains(term, "#"):
				left, right, _ := strings.Cut(term, "#")
				day, err := number(left, 0, 7, weekdays)
				if err != nil {
					return c, err
				}
				nth, err := number(right, 1, 5, nil)
				if err != nil {
					return c, err
				}
				c.nth = append(c.nth, weekly{day % 7, nth})
			default:
				ordinary = append(ordinary, term)
			}
		}
		if i == 4 && len(c.nth) > 0 && len(ordinary) > 0 {
			return c, fmt.Errorf("cannot mix weekday instances and ordinary weekdays")
		}
		f, err := parseField(ordinary, spec.low, spec.high, spec.words)
		if err != nil {
			return c, fmt.Errorf("invalid cron field %d: %w", i+1, err)
		}
		*spec.field = f
	}
	return c, nil
}

func number(text string, low, high int, words []string) (int, error) {
	for i, word := range words {
		if text == word {
			return low + i, nil
		}
	}
	value, err := strconv.Atoi(text)
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("value out of range")
	}
	return value, nil
}

func parseField(terms []string, low, high int, words []string) (field, error) {
	flags := make([]bool, high-low+1)
	for _, term := range terms {
		bounds, stride, stepped := strings.Cut(term, "/")
		step := 1
		var err error
		if stepped {
			step, err = strconv.Atoi(stride)
			if err != nil || step <= 0 {
				return field{}, fmt.Errorf("invalid step")
			}
			// A stride past the whole field still selects its first member.
			step = min(step, high-low+1)
		}
		first, last := low, high
		if bounds != "*" {
			a, b, ranged := strings.Cut(bounds, "-")
			first, err = number(a, low, high, words)
			if err != nil {
				return field{}, err
			}
			switch {
			case ranged:
				last, err = number(b, low, high, words)
				if err != nil {
					return field{}, err
				}
			case !stepped:
				last = first
			}
		}
		width := high - low + 1
		// Sunday has two spellings. Wrap ranges over the seven weekday values,
		// not an extra duplicated Sunday.
		if last < first && len(words) == 7 && high == 7 {
			width = 7
			if first == 7 {
				first = 0
			}
		}
		span := last - first
		if span < 0 {
			span += width
		}
		for n := 0; n <= span; n += step {
			flags[(first-low+n)%width] = true
		}
	}
	out := field{all: true}
	for i, marked := range flags {
		if marked {
			out.values = append(out.values, low+i)
		} else {
			out.all = false
		}
	}
	// Both croniter Sunday spellings mean the same day.
	if len(words) == 7 && high == 7 && out.has(7) && !out.has(0) {
		out.values = append([]int{0}, out.values...)
	}
	if len(words) == 7 && high == 7 && len(out.values) >= 7 && out.has(0) && !out.has(7) {
		out.all = true
	}
	return out, nil
}

func lastDay(year int, month time.Month) int {
	return time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func (c Cron) calendar(local time.Time) bool {
	y, m, d := local.Date()
	if !c.year.all && !c.year.has(y) || !c.month.has(int(m)) {
		return false
	}
	last := lastDay(y, m)
	dom := c.dom.has(d) || c.lastDay && d == last
	for _, w := range c.weekdays {
		if w > last {
			continue
		}
		day := w
		switch time.Date(y, m, w, 0, 0, 0, 0, time.UTC).Weekday() {
		case time.Saturday:
			if w == 1 {
				day += 2
			} else {
				day--
			}
		case time.Sunday:
			if w == last {
				day -= 2
			} else {
				day++
			}
		}
		dom = dom || d == day
	}
	weekday := int(local.Weekday())
	dow := c.dow.has(weekday)
	for _, entry := range c.nth {
		dow = dow || weekday == entry.day && (entry.nth == (d-1)/7+1 || entry.nth == -1 && d+7 > last)
	}
	switch {
	case c.dom.all:
		return dow
	case c.dow.all:
		return dom
	default:
		return dom || dow
	}
}

func (c Cron) Match(at time.Time) bool {
	if c.matchWall(at) {
		return true
	}
	// Croniter shifts a missing wall-time run to the first instant after
	// a forward offset change. Match that instant at the schedule precision.
	start, _ := at.ZoneBounds()
	if start.IsZero() || !at.Truncate(c.precision).Equal(start) {
		return false
	}
	startWall := wallClock(start)
	previous := wallClock(start.Add(-time.Second))
	for wall := previous.Truncate(c.precision).Add(c.precision); wall.Before(startWall); wall = wall.Add(c.precision) {
		if c.matchWall(wall) {
			return true
		}
	}
	return false
}

func (c Cron) matchWall(at time.Time) bool {
	return c.calendar(at) && c.hour.has(at.Hour()) && c.minute.has(at.Minute()) &&
		(c.precision == time.Minute || c.second.has(at.Second()))
}

func Matches(expr string, at time.Time) bool { c, err := Parse(expr); return err == nil && c.Match(at) }

// Next chooses the earliest future instant, including the other occurrence
// of a repeated local time. A spring-gap selection fires at the gap's end.
func (c Cron) Next(after time.Time) (time.Time, bool) {
	loc := after.Location()
	y, m, d := after.Date()
	day := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	for ; day.Year() <= y+50 && day.Year() <= 9999; day = day.AddDate(0, 0, 1) {
		if !c.calendar(day) {
			continue
		}
		year, month, date := day.Date()
		noon := time.Date(year, month, date, 12, 0, 0, 0, loc)
		offsets := []int{}
		boundaries := []time.Time{}
		for _, around := range []time.Time{noon.Add(-36 * time.Hour), noon, noon.Add(36 * time.Hour)} {
			_, off := around.Zone()
			known := false
			for _, old := range offsets {
				known = known || old == off
			}
			if !known {
				offsets = append(offsets, off)
			}
			start, end := around.ZoneBounds()
			boundaries = append(boundaries, start, end)
		}
		var best time.Time
		for _, hour := range c.hour.values {
			for _, minute := range c.minute.values {
				for _, second := range c.second.values {
					wall := day.Add(time.Duration(hour*3600+minute*60+second) * time.Second)
					valid := false
					for _, off := range offsets {
						at := wall.Add(-time.Duration(off) * time.Second).In(loc)
						if !wallClock(at).Equal(wall) {
							continue
						}
						valid = true
						if at.After(after) && (best.IsZero() || at.Before(best)) {
							best = at
						}
					}
					if len(offsets) == 1 && !best.IsZero() {
						return best, true
					}
					if !valid {
						for _, at := range boundaries {
							if at.IsZero() || !at.After(after) {
								continue
							}
							at = at.In(loc)
							if wall.After(wallClock(at.Add(-time.Second))) && wall.Before(wallClock(at)) && (best.IsZero() || at.Before(best)) {
								best = at
							}
						}
					}
				}
			}
		}
		if !best.IsZero() {
			return best, true
		}
	}
	return time.Time{}, false
}

func wallClock(at time.Time) time.Time {
	y, m, d := at.Date()
	h, min, s := at.Clock()
	return time.Date(y, m, d, h, min, s, at.Nanosecond(), time.UTC)
}

func Location(name string) (*time.Location, error) {
	if name == "" || name == "Local" {
		return time.UTC, fmt.Errorf("invalid timezone %q", name)
	}
	if loc, err := time.LoadLocation(name); err == nil {
		return loc, nil
	} else {
		return time.UTC, err
	}
}
