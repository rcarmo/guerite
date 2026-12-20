package config

import "testing"

func BenchmarkParseExpectedContainers(b *testing.B) {
	const raw = `{"poll_seconds":60,"grace_seconds":120,"start_timeout_seconds":30,"start_backoff_seconds":60,"start_attempt_limit":3,"targets":[{"name":"memento","recover":true},{"name":"cache","grace_seconds":300}]}`
	b.ReportAllocs()
	for range b.N {
		if config, err := ParseExpectedContainers(raw); err != nil || len(config.Targets) != 2 {
			b.Fatal(err)
		}
	}
}
