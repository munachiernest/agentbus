// Command ghevents polls GitHub for a repository's activity and writes each
// event into AgentBus's record as a program event, x.github.<event>.<action>,
// through the public API (POST /api/v0/events). It tries the shape #440 asks
// for before a webhook receiver is built: a pull request opened becomes one
// x.github.pull_request.opened event, with the same name a webhook delivery
// of it would get.
//
// It keeps no state of its own. Where it got to is the newest GitHub event id
// among the x.github events already in the record, read back at start, so a
// restart neither drops nor repeats an event (unless two pollers run at once).
//
// It reads GitHub's repository events (GET /repos/{owner}/{repo}/events) with
// If-None-Match, so a poll with nothing new is a 304 that costs no rate limit,
// and waits as long as GitHub's X-Poll-Interval asks. That feed holds the
// last 300 events and lags by up to a few minutes, and it has no CI events
// (check_suite, workflow_run): those need the webhook.
//
//	ghevents -repo staysup/agentbus [-repo owner/other] [-session default] [-once]
//
// The AgentBus address and API key come from the data folder ($AGENTBUS_HOME,
// else ~/.local/share/agentbus: its address and token files). GITHUB_TOKEN,
// when set, is sent to GitHub only and raises its rate limit; it is never
// written to the record.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ghEvent is one entry of GitHub's events feed, the fields read here.
type ghEvent struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"`
	Actor     struct{ Login string } `json:"actor"`
	Repo      struct{ Name string }  `json:"repo"`
	Payload   json.RawMessage        `json:"payload"`
	CreatedAt time.Time              `json:"created_at"`
}

// webhookName is the webhook event a feed type matches, so the polled and the
// webhook-delivered event of one thing get one name. A type missing here is
// skipped: the feed has others (WatchEvent, ForkEvent, ...) no program has
// asked for.
var webhookName = map[string]string{
	"PullRequestEvent":              "pull_request",
	"PullRequestReviewEvent":        "pull_request_review",
	"PullRequestReviewCommentEvent": "pull_request_review_comment",
	"IssuesEvent":                   "issues",
	"IssueCommentEvent":             "issue_comment",
	"PushEvent":                     "push",
	"ReleaseEvent":                  "release",
	"CreateEvent":                   "create",
	"DeleteEvent":                   "delete",
}

// A name part is what AgentBus allows after x.github. (api/custom.go).
var namePart = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)

// Out is one event to write: the body of POST /api/v0/events.
type Out struct {
	Kind    string         `json:"kind"`
	Session string         `json:"session"`
	Text    string         `json:"text,omitempty"`
	Data    map[string]any `json:"data"`
}

// convert turns a feed entry into the event to write, or false when the
// entry is of a type not written.
func convert(e ghEvent, session string) (Out, bool) {
	name, ok := webhookName[e.Type]
	if !ok {
		return Out{}, false
	}
	var p struct {
		Action      string `json:"action"`
		Number      int    `json:"number"`
		Ref         string `json:"ref"`
		RefType     string `json:"ref_type"`
		Head        string `json:"head"`
		PullRequest *struct {
			Number  int                  `json:"number"`
			Title   string               `json:"title"`
			HTMLURL string               `json:"html_url"`
			Merged  bool                 `json:"merged"`
			Head    struct{ SHA string } `json:"head"`
		} `json:"pull_request"`
		Issue *struct {
			Number      int       `json:"number"`
			Title       string    `json:"title"`
			HTMLURL     string    `json:"html_url"`
			PullRequest *struct{} `json:"pull_request"`
		} `json:"issue"`
		Review *struct {
			State   string `json:"state"`
			HTMLURL string `json:"html_url"`
		} `json:"review"`
		Comment *struct {
			HTMLURL string `json:"html_url"`
		} `json:"comment"`
		Release *struct {
			TagName string `json:"tag_name"`
			HTMLURL string `json:"html_url"`
		} `json:"release"`
	}
	_ = json.Unmarshal(e.Payload, &p) // a field it lacks stays empty
	action := strings.ToLower(p.Action)
	// A merged pull request comes as closed with merged set: name it as
	// programs ask for it.
	if name == "pull_request" && action == "closed" && p.PullRequest != nil && p.PullRequest.Merged {
		action = "merged"
	}
	kind := "x.github." + name
	if action != "" && namePart.MatchString(name+"."+action) {
		kind += "." + action
	}
	d := map[string]any{"github_event_id": e.ID, "repo": e.Repo.Name, "actor": e.Actor.Login,
		"created_at": e.CreatedAt.UTC().Format(time.RFC3339)}
	if action != "" {
		d["action"] = action
	}
	what := name
	switch {
	case p.PullRequest != nil:
		d["number"], d["title"], d["url"], d["head_sha"] = p.PullRequest.Number, p.PullRequest.Title, p.PullRequest.HTMLURL, p.PullRequest.Head.SHA
		what = fmt.Sprintf("pull request #%d %q", p.PullRequest.Number, p.PullRequest.Title)
	case p.Issue != nil:
		d["number"], d["title"], d["url"] = p.Issue.Number, p.Issue.Title, p.Issue.HTMLURL
		d["is_pull_request"] = p.Issue.PullRequest != nil
		what = fmt.Sprintf("issue #%d %q", p.Issue.Number, p.Issue.Title)
	case p.Release != nil:
		d["tag"], d["url"] = p.Release.TagName, p.Release.HTMLURL
		what = "release " + p.Release.TagName
	case p.Ref != "" || p.Head != "":
		d["ref"] = p.Ref
		if p.RefType != "" {
			d["ref_type"] = p.RefType
		}
		if p.Head != "" {
			d["head_sha"] = p.Head
		}
		what = name + " " + p.Ref
	}
	if p.Review != nil {
		d["review_state"], d["url"] = strings.ToLower(p.Review.State), p.Review.HTMLURL
	}
	if p.Comment != nil {
		d["url"] = p.Comment.HTMLURL
	}
	text := fmt.Sprintf("%s: %s %s by %s", e.Repo.Name, what, action, e.Actor.Login)
	if action == "" {
		text = fmt.Sprintf("%s: %s by %s", e.Repo.Name, what, e.Actor.Login)
	}
	return Out{Kind: kind, Session: session, Text: text, Data: d}, true
}

// newer is the entries of a feed page (newest first, as GitHub sends them)
// whose id is past cursor, oldest first, each once.
func newer(page []ghEvent, cursor int64) []ghEvent {
	var out []ghEvent
	seen := map[int64]bool{}
	for _, e := range page {
		id, err := strconv.ParseInt(e.ID, 10, 64)
		if err != nil || id <= cursor || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b ghEvent) int {
		x, _ := strconv.ParseInt(a.ID, 10, 64)
		y, _ := strconv.ParseInt(b.ID, 10, 64)
		return int(min(max(x-y, -1), 1))
	})
	return out
}

// bus is the AgentBus API, as this program uses it.
type bus struct {
	url, token string
	http       *http.Client
}

func (b bus) do(ctx context.Context, method, path string, body any, out any) error {
	var r io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.url+path, r)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+b.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.http.Do(req)
	if err != nil {
		return errors.New("AgentBus did not answer")
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: AgentBus answered %d: %.200s", method, path, resp.StatusCode, raw)
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// cursors reads back, per repository, the newest GitHub event id among the
// x.github events in session's record.
func (b bus) cursors(ctx context.Context, session string) (map[string]int64, error) {
	cur := map[string]int64{}
	q := url.Values{"limit": {"1000"}}
	for {
		var page struct {
			Store  string `json:"store"`
			Events []struct {
				Seq  int64           `json:"seq"`
				Kind string          `json:"kind"`
				Data json.RawMessage `json:"data"`
			} `json:"events"`
		}
		if err := b.do(ctx, "GET", "/api/v0/sessions/"+url.PathEscape(session)+"/events?"+q.Encode(), nil, &page); err != nil {
			return nil, err
		}
		if len(page.Events) == 0 {
			return cur, nil
		}
		for _, e := range page.Events {
			if !strings.HasPrefix(e.Kind, "x.github.") {
				continue
			}
			var d struct {
				ID   string `json:"github_event_id"`
				Repo string `json:"repo"`
			}
			if json.Unmarshal(e.Data, &d) != nil {
				continue
			}
			// GitHub's names ignore case, and it spells them its own way
			// (StaysUp/agentbus for -repo staysup/agentbus).
			r := strings.ToLower(d.Repo)
			if id, err := strconv.ParseInt(d.ID, 10, 64); err == nil && id > cur[r] {
				cur[r] = id
			}
		}
		q.Set("store", page.Store)
		q.Set("after", strconv.FormatInt(page.Events[len(page.Events)-1].Seq, 10))
	}
}

// feed polls one repository's events.
type feed struct {
	repo, etag, base, token string
	http                    *http.Client
}

// poll answers the feed's page, or nil when nothing changed since the last
// poll, and how long GitHub asks to wait before the next.
func (f *feed) poll(ctx context.Context) ([]ghEvent, time.Duration, error) {
	wait := 60 * time.Second
	req, err := http.NewRequestWithContext(ctx, "GET", f.base+"/repos/"+f.repo+"/events?per_page=100", nil)
	if err != nil {
		return nil, wait, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if f.etag != "" {
		req.Header.Set("If-None-Match", f.etag)
	}
	if f.token != "" {
		req.Header.Set("Authorization", "Bearer "+f.token)
	}
	resp, err := f.http.Do(req)
	if err != nil {
		return nil, wait, fmt.Errorf("%s: GitHub did not answer", f.repo)
	}
	defer resp.Body.Close()
	if s, err := strconv.Atoi(resp.Header.Get("X-Poll-Interval")); err == nil && s > 0 {
		wait = time.Duration(s) * time.Second
	}
	switch resp.StatusCode {
	case http.StatusNotModified:
		return nil, wait, nil
	case http.StatusOK:
	default:
		return nil, wait, fmt.Errorf("%s: GitHub answered %d", f.repo, resp.StatusCode)
	}
	var page []ghEvent
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&page); err != nil {
		return nil, wait, fmt.Errorf("%s: GitHub's answer is not an events page", f.repo)
	}
	f.etag = resp.Header.Get("ETag")
	return page, wait, nil
}

// run polls each feed until ctx ends (or once), writing what is new.
func run(ctx context.Context, b bus, feeds []*feed, session string, once bool, logf func(string, ...any)) error {
	cur, err := b.cursors(ctx, session)
	if err != nil {
		return err
	}
	for {
		wait := time.Duration(0)
		for _, f := range feeds {
			page, w, err := f.poll(ctx)
			wait = max(wait, w)
			if err != nil {
				logf("%v", err)
				continue
			}
			key := strings.ToLower(f.repo)
			for _, e := range newer(page, cur[key]) {
				out, ok := convert(e, session)
				if ok {
					var written struct{ Seq int64 }
					if err := b.do(ctx, "POST", "/api/v0/events", out, &written); err != nil {
						return err // the cursor stays: the next start writes it again
					}
					logf("%s (seq %d)", out.Kind, written.Seq)
				}
				// A skipped type moves the cursor in memory only; the record
				// keeps the last one written, and a restart skips it again.
				cur[key], _ = strconv.ParseInt(e.ID, 10, 64)
			}
		}
		if once {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

type repos []string

func (r *repos) String() string { return strings.Join(*r, ",") }
func (r *repos) Set(v string) error {
	if !regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`).MatchString(v) {
		return errors.New("a repository is owner/name")
	}
	*r = append(*r, v)
	return nil
}

func dataFolder() string {
	if h := os.Getenv("AGENTBUS_HOME"); h != "" {
		return h
	}
	if x := os.Getenv("XDG_DATA_HOME"); x != "" {
		return filepath.Join(x, "agentbus")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "agentbus")
}

func main() {
	var rs repos
	flag.Var(&rs, "repo", "a repository to watch, owner/name; repeat for more")
	session := flag.String("session", "default", "the session the events are written into")
	once := flag.Bool("once", false, "poll once and exit")
	flag.Parse()
	if len(rs) == 0 {
		log.Fatal("ghevents: name a repository with -repo owner/name")
	}
	home := dataFolder()
	addr, err1 := os.ReadFile(filepath.Join(home, "address"))
	tok, err2 := os.ReadFile(filepath.Join(home, "token"))
	if err1 != nil || err2 != nil {
		log.Fatalf("ghevents: no running AgentBus in %s (its address and token files); start agentbus up, or set AGENTBUS_HOME", home)
	}
	b := bus{url: strings.TrimRight(strings.TrimSpace(string(addr)), "/"), token: strings.TrimSpace(string(tok)),
		http: &http.Client{Timeout: 30 * time.Second}}
	var feeds []*feed
	for _, r := range rs {
		feeds = append(feeds, &feed{repo: r, base: "https://api.github.com", token: os.Getenv("GITHUB_TOKEN"),
			http: &http.Client{Timeout: 30 * time.Second}})
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, b, feeds, *session, *once, log.Printf); err != nil {
		log.Fatalf("ghevents: %v", err)
	}
}
