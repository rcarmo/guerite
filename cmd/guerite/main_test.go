package main

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestLoggerTimestampsPreserveZoneOffset(t *testing.T) {
	cases := []struct {
		name, want string
		zone       *time.Location
	}{
		{"UTC", "time=2026-07-01T13:39:23.000Z", time.UTC},
		{"Lisbon summer", "time=2026-07-01T13:39:23.000+01:00", time.FixedZone("WEST", int(time.Hour.Seconds()))},
		{"UTC plus five", "time=2026-07-01T13:39:23.000+05:00", time.FixedZone("PLUS5", 5*60*60)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			logger := newLogger(&out, slog.LevelInfo)
			instant := time.Date(2026, 7, 1, 13, 39, 23, 0, tc.zone)
			record := slog.NewRecord(instant, slog.LevelInfo, "timestamp test", 0)
			if err := logger.Handler().Handle(context.Background(), record); err != nil {
				t.Fatal(err)
			}
			if line := out.String(); !strings.Contains(line, tc.want) {
				t.Fatalf("log line %q does not contain %q", line, tc.want)
			}
		})
	}
}
