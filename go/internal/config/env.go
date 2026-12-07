package config

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

type envReader struct {
	lookup func(string) (string, bool)
	issues []error
}

func (r *envReader) raw(key, fallback string) string {
	if raw, found := r.lookup(key); found {
		return raw
	}
	return fallback
}

func (r *envReader) optionalRaw(key string) *string {
	if raw, found := r.lookup(key); found {
		return &raw
	}
	return nil
}

func pythonSpace(ch rune) bool {
	return unicode.IsSpace(ch) || ch >= '\x1c' && ch <= '\x1f'
}

func (r *envReader) trimmed(key string, fallback *string) *string {
	if text := strings.TrimFunc(r.raw(key, ""), pythonSpace); text != "" {
		return &text
	}
	return fallback
}

func (r *envReader) boolean(key string, fallback bool) bool {
	raw, present := r.lookup(key)
	if !present {
		return fallback
	}
	switch strings.ToLower(strings.TrimFunc(raw, pythonSpace)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

var decimal = regexp.MustCompile(`^[+-]?\p{Nd}(?:_?\p{Nd})*\z`)

func integerText(text string) (string, bool) {
	text = strings.TrimSpace(text)
	if !decimal.MatchString(text) {
		return "", false
	}
	var ascii strings.Builder
	var digits int
	for _, ch := range text {
		switch ch {
		case '+', '-':
			ascii.WriteByte(byte(ch))
		case '_':
			continue
		default:
			digits++
			if digits > 4300 {
				return "", false
			}
			if ch < unicode.MaxASCII {
				ascii.WriteByte(byte(ch))
				continue
			}
			// Nd contains blocks of decimal digits, starting at zero.
			first := ch
			for unicode.IsDigit(first - 1) {
				first--
			}
			ascii.WriteByte(byte('0' + (ch-first)%10))
		}
	}
	return ascii.String(), true
}

func (r *envReader) readInteger(key string, optional bool) (int64, bool) {
	text, valid := integerText(r.raw(key, ""))
	if !valid {
		return 0, false
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if optional && (value < 0 || err != nil && strings.HasPrefix(text, "-")) {
		return 0, false
	}
	if err != nil {
		r.issues = append(r.issues, fmt.Errorf("%s is outside signed 64-bit range", key))
		return 0, false
	}
	return value, true
}

func (r *envReader) integer(key string, fallback int64) int64 {
	if value, ok := r.readInteger(key, false); ok {
		return value
	}
	return fallback
}

func intPointer(value int64) *int64 { return &value }

func (r *envReader) optionalInteger(key string, fallback *int64) *int64 {
	if value, ok := r.readInteger(key, true); ok {
		return &value
	}
	return fallback
}

func (r *envReader) notifications(key, fallback string) []string {
	events := []string{}
	for _, word := range strings.Split(r.raw(key, fallback), ",") {
		word = strings.ToLower(strings.TrimFunc(word, pythonSpace))
		switch word {
		case "all":
			return []string{"detect", "health", "health_check", "prune", "recreate", "restart", "startup", "update"}
		case "":
		default:
			events = append(events, word)
		}
	}
	if len(events) == 0 && fallback != "" {
		return []string{fallback}
	}
	slices.Sort(events)
	return slices.Compact(events)
}

func (r *envReader) words(key, fallback string) []string {
	names := strings.FieldsFunc(r.raw(key, fallback), func(ch rune) bool { return ch == ',' || pythonSpace(ch) })
	if names == nil {
		return []string{}
	}
	slices.Sort(names)
	return slices.Compact(names)
}
