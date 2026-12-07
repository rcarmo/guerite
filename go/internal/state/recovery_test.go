package state

import (
	"encoding/json"
	"math/big"
	"os"
	"reflect"
	"strings"
	"testing"
)

const recoveryFixtures = "testdata/recovery_cases.json"

type recoveryCase struct {
	Title, Op, Name, ID, Base, Suffix, Original, Target, Primary string
	Live, Current                                                *string
	Kind                                                         RecoveryKind
	Timestamp, Count                                             int64
	Want                                                         any
}

func readRecoveryCases(t *testing.T) []recoveryCase {
	t.Helper()
	data, err := os.ReadFile(recoveryFixtures)
	if err != nil {
		t.Fatal(err)
	}
	var cases []recoveryCase
	if err := json.Unmarshal(data, &cases); err != nil || len(cases) == 0 {
		t.Fatalf("unusable recovery fixtures: %v", err)
	}
	return cases
}

func runRecoveryCase(t *testing.T, c recoveryCase) any {
	t.Helper()
	switch c.Op {
	case "parse":
		var details any
		if parsed := ParseRecoveryName(c.Name); parsed != nil {
			details = []any{parsed.BaseName, string(parsed.Kind), parsed.Suffix, decimalString(parsed.Timestamp), decimalString(parsed.FailCount)}
		}
		return []any{details, StripRecoverySuffix(c.Name)}
	case "format":
		return FormatRecoveryName(c.Base, c.Kind, c.Suffix, c.Timestamp, c.Count)
	case "stalled":
		return ResolveStalledRecoveryBase(c.ID, c.Base, c.Live)
	case "manual":
		if !ManualUpgradeResolved(c.Current, c.Original, c.Target) {
			return nil
		}
		live := ""
		if c.Live != nil {
			live = *c.Live
		}
		return ResolveManualRecoveryBase(c.ID, c.Base, live)
	case "paths":
		p := StatePathsFromPrimary(c.Primary)
		return []any{p.HealthBackoff, p.KnownContainers, p.Upgrades}
	default:
		t.Fatalf("unknown recovery operation %q", c.Op)
		return nil
	}
}

func decimalString(value *big.Int) any {
	if value == nil {
		return nil
	}
	return value.String()
}

func TestRecoveryCases(t *testing.T) {
	for _, c := range readRecoveryCases(t) {
		t.Run(c.Title, func(t *testing.T) {
			if got := runRecoveryCase(t, c); !reflect.DeepEqual(got, c.Want) {
				t.Fatalf("got %#v, want %#v", got, c.Want)
			}
		})
	}
}

func TestPythonRecoveryParity(t *testing.T) {
	result := runPythonOracle(t, "testdata/recovery_oracle.py", recoveryFixtures)
	var oracle []any
	if err := json.Unmarshal(result, &oracle); err != nil {
		t.Fatalf("invalid Python result: %v: %s", err, result)
	}
	cases := readRecoveryCases(t)
	if len(cases) != len(oracle) {
		t.Fatalf("Python returned %d scenarios, want %d", len(oracle), len(cases))
	}
	for i, c := range cases {
		t.Run(c.Title, func(t *testing.T) {
			if got := runRecoveryCase(t, c); !reflect.DeepEqual(got, oracle[i]) {
				t.Fatalf("got %#v, Python returned %#v", got, oracle[i])
			}
		})
	}
}

func TestRecoveryNameLongNumbers(t *testing.T) {
	ts, count := strings.Repeat("9", 250), strings.Repeat("8", 300)
	parsed := ParseRecoveryName("app-guerite-failed-token-" + ts + "-" + count)
	if parsed == nil || parsed.Timestamp.String() != ts || parsed.FailCount.String() != count {
		t.Fatal("recognised Python integers must not be truncated to machine words")
	}
	limit := strings.Repeat("١", 4300)
	if ParseRecoveryName("app-guerite-failed-token-"+limit+"-2") == nil {
		t.Fatal("the Python default limit counts decimal code points, not bytes")
	}
	name := "app-guerite-failed-token-" + limit + "١-2"
	if ParseRecoveryName(name) != nil || StripRecoverySuffix(name) != name {
		t.Fatal("a name Python rejects must not be stripped")
	}
}

func TestStatePathsRejectLexicalAliases(t *testing.T) {
	for _, p := range []StatePaths{
		StatePathsFromPrimary("/var/guerite-state"),
		StatePathsFromPrimary(""),
		{HealthBackoff: "state.json", KnownContainers: "data/../state.json", Upgrades: "upgrade.json"},
	} {
		if p.ValidateDistinct() == nil {
			t.Errorf("unexpectedly accepted %+v", p)
		}
	}
	if err := StatePathsFromPrimary("/var/archive.json/state.json").ValidateDistinct(); err != nil {
		t.Fatal(err)
	}
}
