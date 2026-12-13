package route

import (
	"reflect"
	"strings"
	"testing"
)

func TestOverlappingRoutes(t *testing.T) {
	for _, tc := range []struct {
		name, path, key, otherPath, otherKey string
		overlaps                             bool
	}{
		{"literal and capture", "/jobs/{id}", "/jobs/*", "/jobs/current", "/jobs/current", true},
		{"different prefixes", "/jobs/{id}", "/jobs/*", "/users/{id}", "/users/*", false},
		{"different lengths", "/jobs/{id}", "/jobs/*", "/jobs/{id}/events", "/jobs/*/events", false},
		{"empty deep capture", "/{name=jobs/**}/events", "/jobs/**/events", "/jobs/events", "/jobs/events", true},
		{"two deep captures", "/{name=jobs/**}/events", "/jobs/**/events", "/{name=jobs/current/**}/events", "/jobs/current/**/events", true},
		{"different deep tails", "/{name=jobs/**}/events", "/jobs/**/events", "/{name=jobs/**}/status", "/jobs/**/status", false},
		{"capture and custom verb", "/jobs/{id}", "/jobs/*", "/jobs/{id}:cancel", "/jobs/*:cancel", false},
		{"deep capture and custom verb", "/{name=jobs/**}", "/jobs/**", "/jobs/{id}:cancel", "/jobs/*:cancel", false},
		{"literal and custom verb", "/jobs/current:cancel", "/jobs/current:cancel", "/jobs/{id}:cancel", "/jobs/*:cancel", true},
		{"different verbs", "/jobs/{id}:cancel", "/jobs/*:cancel", "/jobs/{id}:retry", "/jobs/*:retry", false},
		{"multi-part verb", "/jobs/{id}:action:cancel", "/jobs/*:action:cancel", "/jobs/current:action:cancel", "/jobs/current:action:cancel", true},
		{"deep with custom verb", "/{name=jobs/**}:watch", "/jobs/**:watch", "/jobs:watch", "/jobs:watch", true},
		{"root and capture", "/", "/", "/{id}", "/*", false},
		{"root and deep capture", "/", "/", "/{path=**}", "/**", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := Compile(tc.path)
			if err != nil || a.Key() != tc.key {
				t.Fatalf("compile %s: %s, %v", tc.path, a.Key(), err)
			}
			b, err := Compile(tc.otherPath)
			if err != nil || b.Key() != tc.otherKey {
				t.Fatalf("compile %s: %s, %v", tc.otherPath, b.Key(), err)
			}
			if a.Overlaps(b) != tc.overlaps || b.Overlaps(a) != tc.overlaps {
				t.Fatalf("overlap(%s, %s) want %t", tc.path, tc.otherPath, tc.overlaps)
			}
		})
	}
}

func TestMatch(t *testing.T) {
	for _, tc := range []struct {
		path, value string
		fields      map[string]string
		match       bool
	}{
		{"/", "/", nil, true}, {"/", "/wrong", nil, false},
		{"/x/{name=projects/*}/children/{id}:run", "/x/projects/w/children/42:run", map[string]string{"name": "projects/w", "id": "42"}, true},
		{"/{name=jobs/**}/events/{id}", "/jobs/events/42", map[string]string{"name": "jobs", "id": "42"}, true},
		{"/{name=jobs/**}/events/{id}", "/jobs/one/two/events/42", map[string]string{"name": "jobs/one/two", "id": "42"}, true},
		{"/{name=jobs/**}/events/{id}", "/jobs/one/two/status/42", nil, false},
		{"/{id}:run", "/:run", nil, false},
		{"/{id}:run", "/x:other", nil, false},
		{"/{id}", "x", nil, false},
		{"/x/{id}", "/x/x/y", nil, false},
		{"/x/{id}", "/x/", nil, false},
		{"/{id}", "/", nil, false},
		{"/{name=x/*}/y", "/x//y", nil, false},
		{"/x/{path=**}", "/x/", map[string]string{"path": ""}, true},
	} {
		t.Run(tc.path+" "+tc.value, func(t *testing.T) {
			p, err := Compile(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := p.Match(tc.value)
			if ok != tc.match || !reflect.DeepEqual(got, tc.fields) {
				t.Fatalf("match = %v %t, want %v %t", got, ok, tc.fields, tc.match)
			}
		})
	}
	p, err := Compile("/{resource.name}/{id}")
	if err != nil || !reflect.DeepEqual(p.Fields(), []string{"resource.name", "id"}) {
		t.Fatal(p.Fields(), err)
	}
}

func TestMatchEscapedSlash(t *testing.T) {
	for _, tc := range []struct {
		template, path, want string
	}{
		{"/x/{name}", "/%78/a%2Fb%2fc%252F", "a/b/c%2F"},
		{"/x/{name=*}:watch", "/x/a%2Fb:watch", "a/b"},
		{"/{name=x/*}", "/x/a%2Fb", "x/a%2Fb"},
		{"/x/{name=**}", "/x/a%2Fb/c%2fd%20e%252F", "a%2Fb/c%2fd e%2F"},
		{"/x/{name=**}", "/x/a%2Fb", "a%2Fb"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			p, err := Compile(tc.template)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := p.Match(tc.path)
			if !ok || got["name"] != tc.want {
				t.Fatalf("match = %v, %t, want name %q", got, ok, tc.want)
			}
		})
	}
}

func TestMalformedTemplates(t *testing.T) {
	for _, path := range []string{"relative", "/x:", "/x//y", "/x/", "/}x", "/{}", "/{id}/{id}", "/{bad-name}", "/{id=**}/**", "/{id=x//y}", "/x?query", "/{x=}", "/{id}bad", "/{id}:bad*"} {
		if _, err := Compile(path); err == nil {
			t.Errorf("accepted malformed path %q", path)
		}
	}
}

func TestPrefix(t *testing.T) {
	for path, want := range map[string]string{
		"/":                       "",
		"/v1/jobs":                "v1/jobs",
		"/v1/jobs/{id}":           "v1/jobs",
		"/v1/jobs/{id}/logs":      "v1/jobs",
		"/v1/jobs:watch":          "v1",
		"/v1/{name=projects/*}":   "v1/projects",
		"/v1/{path=**}":           "v1",
		"/{id}":                   "",
		"/v1/files/{path=**}/raw": "v1/files",
	} {
		tpl, err := Compile(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(tpl.Prefix(), "/"); got != want {
			t.Errorf("Prefix(%q) = %q, want %q", path, got, want)
		}
	}
	p, ok := SplitPath("/v1/a%20b")
	if !ok || p.Len() != 2 || p.Segment(0) != "v1" || p.Segment(1) != "a b" {
		t.Fatalf("SplitPath = %v, %v", p, ok)
	}
}

func TestCoversAndConflicts(t *testing.T) {
	for _, tc := range []struct {
		wide, narrow      string
		covers, conflicts bool // covers: wide covers narrow; conflicts is symmetric
		reverse           bool // narrow covers wide
	}{
		{"/users/{id}", "/users/me", true, false, false},
		{"/users/{id}", "/users/{uid}", true, true, true},
		{"/{name=v1/**}", "/v1/items/{id}", true, false, false},
		{"/v1/{path=**}", "/v1/{id}", true, false, false},
		{"/a/{x}/c", "/a/b/{y}", false, true, false},
		{"/jobs/{id}", "/jobs/{id}:cancel", false, false, false},
		{"/jobs/{id}:cancel", "/jobs/current:cancel", true, false, false},
		{"/jobs/{id}:cancel", "/jobs/{id}:action:cancel", true, false, false},
		{"/jobs/current:cancel", "/jobs/{id}:action:cancel", false, false, false},
		{"/jobs/{id}:action:cancel", "/jobs/current:action:cancel", true, false, false},
		{"/jobs/{id}:cancel", "/jobs/x:action:cancel", true, false, false},
		{"/jobs/{id}:action:cancel", "/jobs/{id}:cancel", false, false, true},
		{"/{name=jobs/**}:watch", "/jobs/{id}:watch", true, false, false},
		{"/{name=jobs/**}/events", "/jobs/events", true, false, false},
		{"/{name=jobs/**}/events", "/{name=jobs/current/**}/events", true, false, false},
		{"/x/{p=**}", "/x/{id}/{q=**}", true, false, false},
		{"/x/{id}/{q=**}", "/x/{p=**}", false, false, true},
		{"/jobs/{id}", "/users/{id}", false, false, false},
		{"/", "/{path=**}", false, false, true},
	} {
		t.Run(tc.wide+" "+tc.narrow, func(t *testing.T) {
			wide, err := Compile(tc.wide)
			if err != nil {
				t.Fatal(err)
			}
			narrow, err := Compile(tc.narrow)
			if err != nil {
				t.Fatal(err)
			}
			if wide.Covers(narrow) != tc.covers || narrow.Covers(wide) != tc.reverse {
				t.Fatalf("covers = %t, reverse %t", wide.Covers(narrow), narrow.Covers(wide))
			}
			if wide.Conflicts(narrow) != tc.conflicts || narrow.Conflicts(wide) != tc.conflicts {
				t.Fatalf("conflicts = %t", wide.Conflicts(narrow))
			}
		})
	}
}

func TestPathHasVerb(t *testing.T) {
	for _, tc := range []struct {
		path, verb string
		want       bool
	}{
		{"/jobs/7:cancel", ":cancel", true},
		{"/jobs/:cancel", ":cancel", false},
		{"/jobs/7", ":cancel", false},
		{"/jobs/7:cancel", "", false},
		{"/jobs/7:action:cancel", ":action:cancel", true},
		{"/jobs/7%3Acancel", ":cancel", false},
	} {
		p, ok := SplitPath(tc.path)
		if !ok || p.HasVerb(tc.verb) != tc.want {
			t.Errorf("HasVerb(%s, %s) = %t", tc.path, tc.verb, !tc.want)
		}
	}
	if tpl, _ := Compile("/jobs/{id}:cancel"); tpl.Verb() != ":cancel" {
		t.Fatal(tpl.Verb())
	}
}
