// Package route compiles and matches google.api.http path templates.
package route

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

type capture struct {
	name       string
	start, end int
}

// Template is a compiled path with literal, single-segment and deep wildcards.
type Template struct {
	segments []string
	captures []capture
	deep     int
	verb     string
}

var templatePart = regexp.MustCompile(`\{[^{}]+\}|[^/{}]+`)
var fieldPath = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*)*$`)

// Compile validates and compiles an absolute HTTP path template.
func Compile(path string) (Template, error) {
	p := Template{deep: -1}
	if !strings.HasPrefix(path, "/") {
		return p, fmt.Errorf("path %q requires a leading /", path)
	}
	if path == "/" {
		p.segments = []string{""}
		return p, nil
	}
	lastSlash, lastClose := strings.LastIndexByte(path, '/'), strings.LastIndexByte(path, '}')
	verbStart := strings.LastIndexByte(path, ':')
	if lastClose > lastSlash {
		verbStart = -1
		if tail := path[lastClose+1:]; strings.HasPrefix(tail, ":") {
			verbStart = lastClose + 1
		}
	}
	if verbStart > lastSlash {
		p.verb, path = path[verbStart:], path[:verbStart]
		if p.verb == ":" || strings.ContainsAny(p.verb, "{}*?# ") {
			return p, fmt.Errorf("invalid custom verb %q", p.verb)
		}
	}
	rest := path[1:]
	seen := map[string]bool{}
	for _, part := range templatePart.FindAllString(rest, -1) {
		if !strings.HasPrefix(rest, part) {
			return p, fmt.Errorf("invalid path template %q", path)
		}
		rest = strings.TrimPrefix(rest, part)
		if rest != "" && (!strings.HasPrefix(rest, "/") || rest == "/") {
			return p, fmt.Errorf("invalid path template %q", path)
		}
		rest = strings.TrimPrefix(rest, "/")

		var name string
		definition := part
		if strings.HasPrefix(part, "{") {
			var hasTemplate bool
			name, definition, hasTemplate = strings.Cut(part[1:len(part)-1], "=")
			if !fieldPath.MatchString(name) || seen[name] {
				return p, fmt.Errorf("duplicate or invalid path field %q", name)
			}
			seen[name] = true
			if !hasTemplate {
				definition = "*"
			}
		}
		start := len(p.segments)
		for token := range strings.SplitSeq(definition, "/") {
			switch token {
			case "**":
				if p.deep >= 0 {
					return p, fmt.Errorf("more than one deep wildcard in %q", path)
				}
				p.deep = len(p.segments)
			case "*":
			default:
				if token == "" || strings.ContainsAny(token, "{}*?# ") {
					return p, fmt.Errorf("invalid path segment %q", token)
				}
			}
			p.segments = append(p.segments, token)
		}
		if name != "" {
			p.captures = append(p.captures, capture{name, start, len(p.segments)})
		}
	}
	if rest != "" || len(p.segments) == 0 {
		return p, fmt.Errorf("invalid path template %q", path)
	}
	return p, nil
}

// Key returns the matching shape, independent of capture names.
func (p Template) Key() string { return "/" + strings.Join(p.segments, "/") + p.verb }

// Fields returns the names of fields captured by the template.
func (p Template) Fields() []string {
	names := make([]string, 0, len(p.captures))
	for _, c := range p.captures {
		names = append(names, c.name)
	}
	return names
}

var keepEscapedSlash = strings.NewReplacer("%2F", "%252F", "%2f", "%252f")

// Path is a request path split into segments once, so that many templates
// can be matched against it without splitting or decoding it again.
type Path struct {
	raw     []string // escaped segments
	decoded []string // percent-decoded segments; aliases raw when nothing is escaped
}

// SplitPath splits an escaped absolute request path. It reports false when
// the path is not absolute or contains an invalid escape.
func SplitPath(escaped string) (Path, bool) {
	if !strings.HasPrefix(escaped, "/") {
		return Path{}, false
	}
	raw := strings.Split(escaped[1:], "/")
	if !strings.Contains(escaped, "%") {
		return Path{raw: raw, decoded: raw}, true
	}
	decoded := make([]string, len(raw))
	for i, part := range raw {
		var err error
		if decoded[i], err = url.PathUnescape(part); err != nil {
			return Path{}, false
		}
	}
	return Path{raw: raw, decoded: decoded}, true
}

// Len returns the number of segments.
func (p Path) Len() int { return len(p.decoded) }

// Segment returns the decoded segment i.
func (p Path) Segment(i int) string { return p.decoded[i] }

// Prefix returns the leading literal segments that every matching path
// starts with, in decoded form. It is empty when the first segment can vary.
// A router can index templates by it to avoid trying every template.
func (p Template) Prefix() []string {
	n := 0
	for n < len(p.segments) && p.segments[n] != "*" && n != p.deep && !(p.verb != "" && n == len(p.segments)-1) {
		n++
	}
	return p.segments[:n:n]
}

// Match matches an escaped absolute request path.
func (p Template) Match(path string) (map[string]string, bool) {
	split, ok := SplitPath(path)
	if !ok {
		return nil, false
	}
	return p.MatchPath(split)
}

// MatchPath matches a path from SplitPath and returns the decoded captures.
func (p Template) MatchPath(path Path) (map[string]string, bool) {
	n := len(path.raw)
	last := path.raw[n-1]
	if !strings.HasSuffix(last, p.verb) || n < p.minLen() || (p.deep < 0 && n != len(p.segments)) {
		return nil, false
	}
	lastDecoded := path.decoded[n-1]
	if p.verb != "" {
		last = last[:len(last)-len(p.verb)]
		if last == "" {
			return nil, false
		}
		var err error
		if lastDecoded, err = url.PathUnescape(last); err != nil {
			return nil, false
		}
	}
	segment := func(i int) string {
		if i == n-1 {
			return lastDecoded
		}
		return path.decoded[i]
	}
	for i := range n {
		if want := p.segment(i, n); want != "*" && want != segment(i) {
			return nil, false
		}
	}
	if len(p.captures) == 0 {
		return nil, true
	}
	values := make(map[string]string, len(p.captures))
	extra := n - len(p.segments)
	for _, c := range p.captures {
		start, end := c.start, c.end
		if p.deep >= 0 {
			if start > p.deep {
				start += extra
			}
			if end > p.deep {
				end += extra
			}
		}
		includesDeep := c.start <= p.deep && p.deep < c.end
		if end-start == 1 && !includesDeep {
			values[c.name] = segment(start) // Already decoded; %2F stays within the segment.
			continue
		}
		parts := make([]string, end-start)
		copy(parts, path.raw[start:end])
		if end == n && len(parts) > 0 {
			parts[len(parts)-1] = last
		}
		// Multi-segment captures keep %2F escaped so it stays distinct from /.
		value := keepEscapedSlash.Replace(strings.Join(parts, "/"))
		values[c.name], _ = url.PathUnescape(value) // Segments were validated above.
	}
	return values, true
}

func (p Template) minLen() int {
	if p.deep < 0 {
		return len(p.segments)
	}
	return max(1, len(p.segments)-1)
}

func (p Template) segment(index, length int) string {
	if p.deep < 0 || index < p.deep {
		return p.segments[index]
	}
	extra := length - len(p.segments)
	if index <= p.deep+extra {
		return "*"
	}
	return p.segments[index-extra]
}

// Overlaps reports whether both templates can match the same request path.
// A deep wildcard can absorb zero or more segments. Once both fixed prefixes
// and suffixes are disjoint, increasing the length only adds wildcard pairs.
func (p Template) Overlaps(other Template) bool {
	minimum := max(p.minLen(), other.minLen())
	maximum := len(p.segments) + len(other.segments)
	if p.deep < 0 {
		maximum = min(maximum, len(p.segments))
	}
	if other.deep < 0 {
		maximum = min(maximum, len(other.segments))
	}
	for length := minimum; length <= maximum; length++ {
		matches := true
		for i := range length {
			a, b := p.segment(i, length), other.segment(i, length)
			av, bv := "", ""
			if i == length-1 {
				av, bv = p.verb, other.verb
			}
			if !segmentsOverlap(a, av, b, bv) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return false
}

func segmentsOverlap(a, av, b, bv string) bool {
	switch {
	case a == "*" && b == "*":
		return strings.HasSuffix(av, bv) || strings.HasSuffix(bv, av)
	case a == "*":
		return strings.HasSuffix(b+bv, av) && (av == "" || len(b+bv) > len(av))
	case b == "*":
		return strings.HasSuffix(a+av, bv) && (bv == "" || len(a+av) > len(bv))
	default:
		return a+av == b+bv
	}
}
