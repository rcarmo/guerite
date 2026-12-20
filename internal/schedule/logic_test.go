package schedule

import (
	"fmt"
	"testing"
	"time"
)

// Feed valid field choices into an independent minute-by-minute calendar
// model. The expected tick is not derived from Parse, Match or Next.
func FuzzNextIsFirstMatchingUTCMinute(f *testing.F) {
	for _, seed := range [][5]uint16{{0, 1, 0, 0, 0}, {1020, 13, 14, 2, 58}, {103, 0, 24, 7, 0}, {726, 4, 42, 99, 67}, {1440, 60, 23, 6, 59}} {
		f.Add(seed[0], seed[1], seed[2], seed[3], seed[4])
	}
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	f.Fuzz(func(t *testing.T, mins, stepInput, wantHour, wantDay, seconds uint16) {
		step := int(stepInput%60) + 1
		hour := int(wantHour % 24)
		day := time.Weekday(wantDay % 7)
		after := base.Add(time.Duration(mins)*time.Minute + time.Duration(seconds%60)*time.Second)
		expression := fmt.Sprintf("*/%d %d * * %d", step, hour, day)
		pattern, err := Parse(expression)
		if err != nil {
			t.Fatal(err)
		}
		var expected time.Time
		for tick := after.Truncate(time.Minute).Add(time.Minute); tick.Sub(after) <= 8*24*time.Hour; tick = tick.Add(time.Minute) {
			if tick.Minute()%step == 0 && tick.Hour() == hour && tick.Weekday() == day {
				expected = tick
				break
			}
		}
		got, ok := pattern.Next(after)
		if !ok || !got.Equal(expected) || !pattern.Match(got) || !got.After(after) {
			t.Fatalf("%q after %s: got %s (%t), want %s", expression, after, got, ok, expected)
		}
		if pattern.Match(got.Add(-time.Nanosecond)) && step > 1 {
			t.Fatalf("matched the preceding minute: %q at %s", expression, got)
		}
	})
}
