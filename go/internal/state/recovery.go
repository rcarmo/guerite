package state

import (
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// RecoveryKind identifies what role a temporary upgrade container had.
type RecoveryKind string

const (
	RecoveryOld    RecoveryKind = "old"
	RecoveryNew    RecoveryKind = "new"
	RecoveryFailed RecoveryKind = "failed"
)

// RecoveryName is the identity encoded in a temporary container name. The
// legacy short format has neither a timestamp nor a failure count.
type RecoveryName struct {
	BaseName  string
	Kind      RecoveryKind
	Suffix    string
	Timestamp *big.Int
	FailCount *big.Int
}

var (
	// Python's $ can match before a final newline. The simple expression's
	// greedy suffix instead includes that newline because it is not a dash.
	extendedRecoveryName = regexp.MustCompile(`^(.+)-guerite-(old|new|failed)-([^-]+)-(\p{Nd}+)-(\p{Nd}+)(?:\n)?\z`)
	simpleRecoveryName   = regexp.MustCompile(`^(.+)-guerite-(old|new|failed)-([^-]+)\z`)
)

// ParseRecoveryName tries the extended format before the short one. It
// preserves Python's greedy base and accepts Unicode decimal digits.
func ParseRecoveryName(name string) *RecoveryName {
	if match := extendedRecoveryName.FindStringSubmatch(name); match != nil {
		timestamp, ok := recoveryInteger(match[4])
		if !ok {
			return nil
		}
		count, ok := recoveryInteger(match[5])
		if !ok {
			return nil
		}
		return &RecoveryName{match[1], RecoveryKind(match[2]), match[3], timestamp, count}
	}
	if match := simpleRecoveryName.FindStringSubmatch(name); match != nil {
		return &RecoveryName{BaseName: match[1], Kind: RecoveryKind(match[2]), Suffix: match[3]}
	}
	return nil
}

// recoveryInteger follows the default Python 3.11+ decimal conversion limit.
// This limits untrusted input without machine-word truncation of valid names.
func recoveryInteger(s string) (*big.Int, bool) {
	const maxPythonDigits = 4300
	if utf8.RuneCountInString(s) > maxPythonDigits {
		return nil, false
	}
	var ascii strings.Builder
	ascii.Grow(len(s))
	for _, r := range s {
		if r >= '0' && r <= '9' {
			ascii.WriteByte(byte(r))
			continue
		}
		// The expression admits only Nd (decimal) characters. Each Unicode
		// decimal block starts with zero and has ten consecutive values;
		// adjacent blocks can form a longer run.
		first := r
		for unicode.IsDigit(first - 1) {
			first--
		}
		ascii.WriteByte(byte('0' + (r-first)%10))
	}
	return new(big.Int).SetString(ascii.String(), 10)
}

// FormatRecoveryName matches the generator with an explicit Unix timestamp.
// It does not sanitise name parts: invalid input is not a valid recovery name.
func FormatRecoveryName(baseName string, kind RecoveryKind, suffix string, timestamp, failCount int64) string {
	return baseName + "-guerite-" + string(kind) + "-" + suffix + "-" +
		strconv.FormatInt(timestamp, 10) + "-" + strconv.FormatInt(failCount, 10)
}

// StripRecoverySuffix removes nested recovery suffixes until none match.
func StripRecoverySuffix(name string) string {
	for {
		parsed := ParseRecoveryName(name)
		if parsed == nil {
			return name
		}
		name = parsed.BaseName
	}
}

// ResolveStalledRecoveryBase distinguishes a failed inspect (nil) from a
// successful inspect with no name. Python only strips the fallback when the
// inspect succeeds and gives it a container, even if its name is empty.
func ResolveStalledRecoveryBase(containerID, persistedBase string, inspectedName *string) string {
	base := recoveryFallback(containerID, persistedBase)
	if inspectedName == nil {
		return base
	}
	if *inspectedName != "" {
		base = *inspectedName
	}
	return StripRecoverySuffix(base)
}

// ResolveManualRecoveryBase always has a located container, so Python strips
// even the persisted/short-ID fallback when the container name is empty.
func ResolveManualRecoveryBase(containerID, persistedBase, liveName string) string {
	if liveName == "" {
		liveName = recoveryFallback(containerID, persistedBase)
	}
	return StripRecoverySuffix(liveName)
}

// ManualUpgradeResolved identifies a failed upgrade resolved by an external
// image change. Missing image evidence must not clear a failed upgrade.
func ManualUpgradeResolved(currentImageID *string, originalImageID, targetImageID string) bool {
	if currentImageID == nil {
		return false
	}
	if originalImageID != "" {
		return *currentImageID != originalImageID
	}
	return targetImageID == "" || *currentImageID == targetImageID
}

func recoveryFallback(containerID, persistedBase string) string {
	if persistedBase != "" {
		return persistedBase
	}
	return ShortContainerID(containerID)
}

// ShortContainerID returns Python's first 12 code points after the last colon.
func ShortContainerID(containerID string) string {
	short := containerID[strings.LastIndexByte(containerID, ':')+1:]
	remaining := 12
	for offset := range short {
		if remaining == 0 {
			return short[:offset]
		}
		remaining--
	}
	return short
}
