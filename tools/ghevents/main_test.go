package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// AgentBus's rule for a program's kind (api/custom.go).
var customKind = regexp.MustCompile(`^x\.[a-z0-9][a-z0-9_-]{0,31}\.[a-z0-9][a-z0-9_.-]{0,63}$`)

func ev(id, typ, payload string) ghEvent {
	e := ghEvent{ID: id, Type: typ, Payload: json.RawMessage(payload), CreatedAt: time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)}
	e.Actor.Login, e.Repo.Name = "octo", "StaysUp/agentbus" // GitHub's spelling; -repo says staysup/agentbus
	return e
}

func TestConvert(t *testing.T) {
	for _, c := range []struct {
		name, typ, payload, kind, text string
		data                           map[string]any
	}{
		{"pull request opened", "PullRequestEvent",
			`{"action":"opened","number":7,"pull_request":{"number":7,"title":"Fix it","html_url":"https://github.com/staysup/agentbus/pull/7","head":{"sha":"abc"}}}`,
			"x.github.pull_request.opened", `StaysUp/agentbus: pull request #7 "Fix it" opened by octo`,
			map[string]any{"number": 7, "head_sha": "abc", "url": "https://github.com/staysup/agentbus/pull/7"}},
		{"merged is closed with merged set", "PullRequestEvent",
			`{"action":"closed","pull_request":{"number":7,"merged":true}}`, "x.github.pull_request.merged", "", nil},
		{"closed unmerged stays closed", "PullRequestEvent",
			`{"action":"closed","pull_request":{"number":7,"merged":false}}`, "x.github.pull_request.closed", "", nil},
		{"a comment on a pull request says so", "IssueCommentEvent",
			`{"action":"created","issue":{"number":3,"title":"t","pull_request":{}},"comment":{"html_url":"https://c"}}`,
			"x.github.issue_comment.created", "", map[string]any{"is_pull_request": true, "url": "https://c"}},
		{"review", "PullRequestReviewEvent",
			`{"action":"created","pull_request":{"number":7},"review":{"state":"APPROVED","html_url":"https://r"}}`,
			"x.github.pull_request_review.created", "", map[string]any{"review_state": "approved"}},
		{"push has no action", "PushEvent", `{"ref":"refs/heads/main","head":"def"}`,
			"x.github.push", "StaysUp/agentbus: push refs/heads/main by octo", map[string]any{"ref": "refs/heads/main", "head_sha": "def"}},
		{"release", "ReleaseEvent", `{"action":"published","release":{"tag_name":"v0.6.16"}}`,
			"x.github.release.published", "", map[string]any{"tag": "v0.6.16"}},
		{"an action AgentBus would refuse is left off the kind", "IssuesEvent", `{"action":"Weird Action!","issue":{"number":1}}`,
			"x.github.issues", "", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			out, ok := convert(ev("10", c.typ, c.payload), "default")
			if !ok || out.Kind != c.kind || out.Session != "default" {
				t.Fatalf("convert: ok=%v kind=%q, want %q", ok, out.Kind, c.kind)
			}
			if !customKind.MatchString(out.Kind) {
				t.Errorf("kind %q is one AgentBus refuses", out.Kind)
			}
			if c.text != "" && out.Text != c.text {
				t.Errorf("text %q, want %q", out.Text, c.text)
			}
			if out.Data["github_event_id"] != "10" || out.Data["repo"] != "StaysUp/agentbus" || out.Data["actor"] != "octo" {
				t.Errorf("data lacks the event's id, repo or actor: %v", out.Data)
			}
			for k, v := range c.data {
				if fmt.Sprint(out.Data[k]) != fmt.Sprint(v) {
					t.Errorf("data[%s] = %v, want %v", k, out.Data[k], v)
				}
			}
		})
	}
	if _, ok := convert(ev("1", "WatchEvent", `{"action":"started"}`), "default"); ok {
		t.Error("a type no program asked for is written")
	}
}

func TestNewerIsOldestFirstPastTheCursorOnce(t *testing.T) {
	page := []ghEvent{ev("105", "PushEvent", "{}"), ev("104", "PushEvent", "{}"), ev("104", "PushEvent", "{}"),
		ev("103", "PushEvent", "{}"), ev("x", "PushEvent", "{}"), ev("1000", "PushEvent", "{}")}
	var ids []string
	for _, e := range newer(page, 103) {
		ids = append(ids, e.ID)
	}
	if got := strings.Join(ids, ","); got != "104,105,1000" {
		t.Errorf("newer = %s, want 104,105,1000", got)
	}
}

// fakeGitHub serves one repository's feed with an ETag: a poll that sends
// it back gets 304 until the feed changes.
type fakeGitHub struct {
	mu     sync.Mutex
	page   []ghEvent
	polls  int
	not304 int
	auth   string
}

func (g *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.polls++
	g.auth = r.Header.Get("Authorization")
	tag := fmt.Sprintf(`"%d"`, len(g.page))
	w.Header().Set("X-Poll-Interval", "1")
	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	g.not304++
	w.Header().Set("ETag", tag)
	_ = json.NewEncoder(w).Encode(g.page)
}

func (g *fakeGitHub) add(e ghEvent) {
	g.mu.Lock()
	g.page = append([]ghEvent{e}, g.page...) // newest first
	g.mu.Unlock()
}

// fakeBus stores what POST /api/v0/events writes and pages it back as the
// session's events, as AgentBus does.
type fakeBus struct {
	mu      sync.Mutex
	written []Out
	token   string
}

func (b *fakeBus) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.token = r.Header.Get("Authorization")
	switch {
	case r.Method == "POST" && r.URL.Path == "/api/v0/events":
		var o Out
		_ = json.NewDecoder(r.Body).Decode(&o)
		if !customKind.MatchString(o.Kind) {
			http.Error(w, `{"error":"kind"}`, 400)
			return
		}
		b.written = append(b.written, o)
		_ = json.NewEncoder(w).Encode(map[string]any{"seq": len(b.written), "id": "evt"})
	case r.Method == "GET" && r.URL.Path == "/api/v0/sessions/default/events":
		after := 0
		fmt.Sscan(r.URL.Query().Get("after"), &after)
		type e struct {
			Seq  int    `json:"seq"`
			Kind string `json:"kind"`
			Data any    `json:"data"`
		}
		// A framework event first, which the cursor read skips, then what
		// was written, in pages of two.
		all := []e{{Seq: 1, Kind: "turn.completed", Data: map[string]any{"github_event_id": "999999", "repo": "StaysUp/agentbus"}}}
		for i, o := range b.written {
			all = append(all, e{Seq: i + 2, Kind: o.Kind, Data: o.Data})
		}
		evs := []e{}
		for _, x := range all {
			if x.Seq > after && len(evs) < 2 {
				evs = append(evs, x)
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"store": "s1", "events": evs})
	default:
		http.NotFound(w, r)
	}
}

func (b *fakeBus) kinds() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var k []string
	for _, o := range b.written {
		k = append(k, o.Kind+"#"+o.Data["github_event_id"].(string))
	}
	return strings.Join(k, ",")
}

func TestRunWritesEachEventOnceAcrossRestarts(t *testing.T) {
	gh, bs := &fakeGitHub{}, &fakeBus{}
	ghSrv, busSrv := httptest.NewServer(gh), httptest.NewServer(bs)
	defer ghSrv.Close()
	defer busSrv.Close()
	b := bus{url: busSrv.URL, token: "k", http: http.DefaultClient}
	newFeed := func() []*feed {
		return []*feed{{repo: "staysup/agentbus", base: ghSrv.URL, token: "ght", http: http.DefaultClient}}
	}
	quiet := func(string, ...any) {}

	gh.add(ev("1", "PullRequestEvent", `{"action":"opened","pull_request":{"number":1}}`))
	gh.add(ev("2", "WatchEvent", `{"action":"started"}`))
	gh.add(ev("3", "IssuesEvent", `{"action":"opened","issue":{"number":2}}`))
	if err := run(context.Background(), b, newFeed(), "default", true, quiet); err != nil {
		t.Fatal(err)
	}
	if got, want := bs.kinds(), "x.github.pull_request.opened#1,x.github.issues.opened#3"; got != want {
		t.Fatalf("first run wrote %s, want %s", got, want)
	}

	// A restart reads where it got to from the record: nothing again.
	if err := run(context.Background(), b, newFeed(), "default", true, quiet); err != nil {
		t.Fatal(err)
	}
	gh.add(ev("4", "PushEvent", `{"ref":"refs/heads/main"}`))
	gh.add(ev("5", "PullRequestEvent", `{"action":"closed","pull_request":{"number":1,"merged":true}}`))
	if err := run(context.Background(), b, newFeed(), "default", true, quiet); err != nil {
		t.Fatal(err)
	}
	want := "x.github.pull_request.opened#1,x.github.issues.opened#3,x.github.push#4,x.github.pull_request.merged#5"
	if got := bs.kinds(); got != want {
		t.Fatalf("after restarts wrote %s, want %s", got, want)
	}
	if bs.token != "Bearer k" || gh.auth != "Bearer ght" {
		t.Errorf("tokens went to the wrong place: AgentBus got %q, GitHub got %q", bs.token, gh.auth)
	}
	for _, o := range bs.written {
		for _, v := range o.Data {
			if strings.Contains(fmt.Sprint(v), "ght") {
				t.Errorf("the GitHub token reached the record: %v", o.Data)
			}
		}
	}
}

func TestPollSendsTheETagAndKeepsGitHubsInterval(t *testing.T) {
	gh := &fakeGitHub{}
	srv := httptest.NewServer(gh)
	defer srv.Close()
	gh.add(ev("1", "PushEvent", "{}"))
	f := &feed{repo: "o/r", base: srv.URL, http: http.DefaultClient}
	page, wait, err := f.poll(context.Background())
	if err != nil || len(page) != 1 || wait != time.Second {
		t.Fatalf("first poll: %d events, wait %v, %v", len(page), wait, err)
	}
	page, _, err = f.poll(context.Background())
	if err != nil || page != nil || gh.not304 != 1 {
		t.Fatalf("an unchanged feed was read again: %d events, %d full answers, %v", len(page), gh.not304, err)
	}
	gh.add(ev("2", "PushEvent", "{}"))
	if page, _, _ = f.poll(context.Background()); len(page) != 2 {
		t.Fatalf("a changed feed: %d events, want 2", len(page))
	}
}
