package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream"
	"github.com/klauspost/compress/zstd"

	"github.com/flo-bit/alluvium/internal/build"
	"github.com/flo-bit/alluvium/internal/snapshot"
)

func TestMain(m *testing.M) {
	// Frames of a few kilobytes, so the fixture's collections span many.
	snapshot.ShrinkFramesForTest()
	os.Exit(m.Run())
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func put(did, collection, rkey string) jetstream.Event {
	return jetstream.Event{DID: did, Kind: jetstream.KindCommit, Commit: &jetstream.Commit{
		Operation: jetstream.OpCreate, Collection: collection, Rkey: rkey, Rev: "rev", CID: "cid",
		Record: map[string]any{"text": strings.Repeat("some text ", 20)},
	}}
}

// fixture is a network of three collections. x.app.post is large and includes
// DIDs that sort differently as URIs than as keys; did:plc:gone is hidden.
func fixture() []jetstream.Event {
	var events []jetstream.Event
	dids := []string{"did:web:a", "did:web:a.example", "did:web:a-b.example", "did:web:a%3A8080", "did:plc:gone"}
	for i := 0; i < 40; i++ {
		dids = append(dids, fmt.Sprintf("did:plc:%03d", i))
	}
	for _, did := range dids {
		for i := 0; i < 12; i++ {
			events = append(events, put(did, "x.app.post", fmt.Sprintf("r%02d", i)))
		}
		events = append(events, put(did, "x.app.profile", "self"))
	}
	events = append(events, put("did:plc:000", "x.app.like", "1"), put("did:plc:gone", "x.app.like", "1"))
	events = append(events, jetstream.Event{DID: "did:plc:gone", Kind: jetstream.KindAccount, Account: &jetstream.Account{Status: "takendown"}})
	return events
}

// publish builds a snapshot from events, the last of them witnessed at
// the given age.
func publish(t *testing.T, root string, events []jetstream.Event, age time.Duration) {
	t.Helper()
	publishFormat(t, root, events, age, 0)
}

func publishFormat(t *testing.T, root string, events []jetstream.Event, age time.Duration, format int) {
	t.Helper()
	last := time.Now().Add(-age).UnixMicro()
	for i := range events {
		events[i].Seq = uint64(i + 1)
		events[i].TimeUS = last - int64(len(events)-1-i)
	}
	source := func(ctx context.Context, after uint64) iter.Seq2[[]jetstream.Event, error] {
		return func(yield func([]jetstream.Event, error) bool) {
			yield(events[min(int(after), len(events)):], nil)
		}
	}
	if _, err := build.Run(context.Background(), build.Config{
		Root: root, Source: source, Through: uint64(len(events)), Excludes: []string{"app.bsky.*"}, Logger: quiet, Format: format,
	}); err != nil {
		t.Fatal(err)
	}
}

func newTestServer(t *testing.T, s *Server) *httptest.Server {
	t.Helper()
	s.Logger = quiet
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv
}

// export fetches an export with the given Accept-Encoding ("" for none)
// and returns its lines and headers. Only "zstd" is answered compressed.
func export(t *testing.T, srv *httptest.Server, accept string, query url.Values) ([]string, http.Header) {
	t.Helper()
	req, _ := http.NewRequest("GET", srv.URL+"/export?"+query.Encode(), nil)
	// Setting the header also stops the transport from asking for gzip.
	req.Header.Set("Accept-Encoding", accept)
	if accept == "" {
		req.Header.Set("Accept-Encoding", "identity")
	}
	encoding := ""
	if accept == "zstd" {
		encoding = "zstd"
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != 200 {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("export %v: %d %s", query, res.StatusCode, body)
	}
	if got := res.Header.Get("Content-Encoding"); got != encoding {
		t.Fatalf("Content-Encoding %q, want %q", got, encoding)
	}
	var body io.Reader = res.Body
	switch encoding {
	case "zstd":
		dec, err := zstd.NewReader(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		defer dec.Close()
		body = dec
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(raw), "\n") {
		t.Fatal("export does not end with a newline")
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n"), res.Header
}

type endLine struct {
	End     bool   `json:"end"`
	Cursor  uint64 `json:"cursor"`
	TimeUS  int64  `json:"time_us"`
	Records int    `json:"records"`
}

// records splits an export into its record URIs and its end line,
// checking that the two agree.
func records(t *testing.T, lines []string) ([]string, endLine) {
	t.Helper()
	var end endLine
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &end); err != nil || !end.End {
		t.Fatalf("last line is not an end line: %s", lines[len(lines)-1])
	}
	var uris []string
	for _, line := range lines[:len(lines)-1] {
		var rec struct {
			URI    string         `json:"uri"`
			CID    string         `json:"cid"`
			Rev    string         `json:"rev"`
			TimeUS int64          `json:"time_us"`
			Record map[string]any `json:"record"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil || rec.CID != "cid" || rec.Rev != "rev" || rec.TimeUS == 0 || rec.Record["text"] == nil {
			t.Fatalf("bad record line: %s", line)
		}
		uris = append(uris, rec.URI)
	}
	if end.Records != len(uris) {
		t.Fatalf("end line counts %d records, response has %d", end.Records, len(uris))
	}
	return uris, end
}

func TestExport(t *testing.T) {
	for _, format := range []int{1, 2} {
		t.Run(fmt.Sprint("format ", format), func(t *testing.T) { testExport(t, format) })
	}
}

func testExport(t *testing.T, format int) {
	root := t.TempDir()
	events := fixture()
	publishFormat(t, root, events, time.Minute, format)
	srv := newTestServer(t, &Server{Root: root})

	all := url.Values{"collection": {"x.app.profile", "x.app.post", "x.app.like", "x.app.absent"}}
	lines, header := export(t, srv, "zstd", all)
	uris, end := records(t, lines)

	// Collections in order, records in key order, the hidden account left out.
	var want []string
	for _, ev := range events {
		if ev.Commit != nil && ev.DID != "did:plc:gone" {
			want = append(want, "at://"+ev.DID+"/"+ev.Commit.Collection+"/"+ev.Commit.Rkey)
		}
	}
	slices.SortFunc(want, func(a, b string) int {
		ka, _ := snapshot.ParseURI(a)
		kb, _ := snapshot.ParseURI(b)
		return ka.Compare(kb)
	})
	if !slices.Equal(uris, want) {
		t.Fatalf("exported %d records, want %d in key order", len(uris), len(want))
	}
	if slices.IsSorted(uris) {
		t.Error("the fixture was meant to sort differently by URI")
	}
	last := events[len(events)-1]
	if end.Cursor != last.Seq || end.TimeUS != last.TimeUS {
		t.Errorf("end line %+v, want cursor %d time %d", end, last.Seq, last.TimeUS)
	}
	if header.Get("Alluvium-Cursor") != fmt.Sprint(last.Seq) || header.Get("Alluvium-Time-Us") != fmt.Sprint(last.TimeUS) || header.Get("Alluvium-Snapshot") != fmt.Sprint(last.Seq) {
		t.Errorf("headers %v", header)
	}

	// Every encoding carries the same lines; gzip-only clients get them
	// uncompressed.
	for _, encoding := range []string{"gzip", ""} {
		if got, _ := export(t, srv, encoding, all); !slices.Equal(got, lines) {
			t.Errorf("encoding %q: different lines", encoding)
		}
	}

	// Resuming after any record continues with the next one: inside a
	// frame, at a frame's edge, at a collection's end.
	for _, encoding := range []string{"zstd", "gzip", ""} {
		for i := 0; i < len(uris); i += 7 {
			q := url.Values{"collection": all["collection"], "after": {uris[i]}}
			got, _ := export(t, srv, encoding, q)
			rest, _ := records(t, got)
			if !slices.Equal(rest, uris[i+1:]) {
				t.Fatalf("encoding %q: after %s got %d records, want %d", encoding, uris[i], len(rest), len(uris)-i-1)
			}
		}
	}
	for _, tc := range []struct {
		after string
		first string // the record the response starts with
	}{
		{"at://did:plc:000/x.app.post/r05x", "at://did:plc:000/x.app.post/r06"},   // a record that is gone
		{"at://did:web:a/x.app.post/zzz", "at://did:web:a%3A8080/x.app.post/r00"}, // not at://did:web:a.example
		{"at://did:plc:000/x.app.like/0", "at://did:plc:000/x.app.like/1"},        // before a collection's first
		{"at://did:plc:zzz/x.app.like/1", "at://did:plc:000/x.app.post/r00"},      // past a collection's last
		{"at://did:plc:000/x.app.other/1", "at://did:plc:000/x.app.post/r00"},     // a collection not requested
		{"at://did:plc:000/x.app.zzz/1", ""},                                      // past everything
		{uris[len(uris)-1], ""},                                                   // the very last record
		{"at://did:plc:gone/x.app.post/r03", "at://did:web:a/x.app.post/r00"},     // a record now hidden
	} {
		got, _ := export(t, srv, "zstd", url.Values{"collection": all["collection"], "after": {tc.after}})
		rest, _ := records(t, got)
		if first := append(rest, "")[0]; first != tc.first {
			t.Errorf("after %s: starts with %q, want %q", tc.after, first, tc.first)
		}
	}

	for _, bad := range []string{"", "collection=x.*", "collection=bad+nsid", "collection=x.post", "collection=a..b.c", "collection=a.b.c.", "collection=a.b.c%2Fd", "collection=x.app.post&collection=x.app.post", "collection=x.app.post&after=nonsense", "collection=x.app.post&after=at://did:plc:000/x.app.post"} {
		res, err := http.Get(srv.URL + "/export?" + bad)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("export?%s: %d", bad, res.StatusCode)
		}
	}
}

// A collection the snapshot excludes is refused, not exported empty.
func TestExportExcluded(t *testing.T) {
	root := t.TempDir()
	events := append(fixture(), put("did:plc:000", "app.bsky.feed.post", "1"), put("did:plc:000", "x.app.spam", "1"))
	for i := range events {
		events[i].Seq = uint64(i + 1)
		events[i].TimeUS = time.Now().Add(-time.Minute).UnixMicro() + int64(i)
	}
	source := func(ctx context.Context, after uint64) iter.Seq2[[]jetstream.Event, error] {
		return func(yield func([]jetstream.Event, error) bool) { yield(events[min(int(after), len(events)):], nil) }
	}
	if _, err := build.Run(context.Background(), build.Config{
		Root: root, Source: source, Through: uint64(len(events)), Excludes: []string{"app.bsky.*", "x.app.spam"}, Logger: quiet,
	}); err != nil {
		t.Fatal(err)
	}
	srv := newTestServer(t, &Server{Root: root})
	snap, _ := snapshot.Current(root)
	for _, nsid := range []string{"app.bsky.feed.post", "x.app.spam"} {
		if _, found := snap.Collection(nsid); found {
			t.Errorf("the snapshot holds %s", nsid)
		}
	}
	for _, q := range []string{
		"collection=app.bsky.feed.post", "collection=x.app.spam",
		"collection=x.app.post&collection=app.bsky.feed.like",
		"collection=x.app.post&after=at://did:plc:000/x.app.post/r01&collection=x.app.spam",
	} {
		res, err := http.Get(srv.URL + "/export?" + q)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if res.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "CollectionExcluded") {
			t.Errorf("export?%s: %d %s", q, res.StatusCode, body)
		}
	}
	if lines, _ := export(t, srv, "zstd", url.Values{"collection": {"x.app.like", "x.app.spamx"}}); len(lines) != 2 { // one record and the end line
		t.Errorf("export of collections not excluded: %d lines", len(lines))
	}
}

// An index that lost whole lines would export fewer records with a
// matching end line; the manifest's count catches it.
func TestExportTruncatedIndex(t *testing.T) {
	root := t.TempDir()
	publish(t, root, fixture(), time.Minute)
	snap, _ := snapshot.Current(root)
	c, _ := snap.Collection("x.app.post")
	idx := strings.TrimSuffix(snap.DataPath(c), ".zst") + ".idx"
	raw, _ := os.ReadFile(idx)
	lines := strings.SplitAfter(string(raw), "\n")
	if err := os.WriteFile(idx, []byte(strings.Join(lines[:len(lines)-2], "")), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := newTestServer(t, &Server{Root: root})
	res, err := http.Get(srv.URL + "/export?collection=x.app.post")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusInternalServerError {
		t.Errorf("status %d", res.StatusCode)
	}
}

// An export that began before a build replaced its snapshot finishes from
// it: the build leaves a snapshot an export holds for the next one to
// remove.
func TestExportOutlivesItsSnapshot(t *testing.T) {
	root := t.TempDir()
	// Large enough that the response does not fit in socket buffers, so
	// the handler is still streaming while the builds run.
	var events []jetstream.Event
	for i := range 100_000 {
		events = append(events, put(fmt.Sprintf("did:plc:%06d", i), "x.app.post", "1"))
	}
	publish(t, root, events, time.Minute)
	srv := newTestServer(t, &Server{Root: root})
	want, _ := export(t, srv, "zstd", url.Values{"collection": {"x.app.post"}})

	req, _ := http.NewRequest("GET", srv.URL+"/export?collection=x.app.post", nil)
	req.Header.Set("Accept-Encoding", "identity")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	first := make([]byte, 100)
	if _, err := io.ReadFull(res.Body, first); err != nil {
		t.Fatal(err)
	}
	// Two builds: the first keeps the held snapshot as the previous one,
	// the second would remove it.
	for i := range 2 {
		events = append(events, put(fmt.Sprintf("did:plc:new%d", i), "x.app.like", "1"))
		publish(t, root, slices.Clone(events), time.Minute)
	}
	if _, err := os.Stat(filepath.Join(root, fmt.Sprint(len(events)-2))); err != nil {
		t.Fatalf("the held snapshot was removed: %v", err)
	}
	rest, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Split(strings.TrimSuffix(string(first)+string(rest), "\n"), "\n"); !slices.Equal(got, want) {
		t.Fatalf("got %d lines, want %d", len(got), len(want))
	}
}

// A client that stops reading is cut off, and its snapshot released.
func TestExportWriteTimeout(t *testing.T) {
	root := t.TempDir()
	var events []jetstream.Event
	for i := range 100_000 {
		events = append(events, put(fmt.Sprintf("did:plc:%06d", i), "x.app.post", "1"))
	}
	publish(t, root, events, time.Minute)
	srv := newTestServer(t, &Server{Root: root, WriteTimeout: 300 * time.Millisecond})
	req, _ := http.NewRequest("GET", srv.URL+"/export?collection=x.app.post", nil)
	req.Header.Set("Accept-Encoding", "identity")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	time.Sleep(2 * time.Second) // not reading
	snap, _ := snapshot.Current(root)
	release, err := snap.Hold()
	if err != nil {
		t.Fatal(err)
	}
	release()
	// The snapshot is free once the export has given up: Prune would
	// remove it.
	f, _ := os.Open(snap.Dir)
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Errorf("the stalled export still holds its snapshot: %v", err)
	}
	if _, err := io.ReadAll(res.Body); err == nil {
		t.Error("a stalled export completed")
	}
}

func getJSON(t *testing.T, url string, wantStatus int) map[string]any {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != wantStatus {
		t.Fatalf("%s: status %d, want %d", url, res.StatusCode, wantStatus)
	}
	var body map[string]any
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestHeadAndCollections(t *testing.T) {
	root := t.TempDir()
	srv := newTestServer(t, &Server{Root: root})
	for _, path := range []string{"/alluvium/head", "/collections", "/alluvium/health", "/alluvium/status", "/export?collection=x.app.post"} {
		if body := getJSON(t, srv.URL+path, http.StatusServiceUnavailable); body["error"] != "NoSnapshot" {
			t.Errorf("%s before the first snapshot: %v", path, body)
		}
	}

	events := fixture()
	publish(t, root, events, time.Minute)
	head := getJSON(t, srv.URL+"/alluvium/head", 200)
	if head["cursor"] != float64(len(events)) || head["time_us"] != float64(events[len(events)-1].TimeUS) ||
		head["snapshot"] != fmt.Sprint(len(events)) || fmt.Sprint(head["excludes"]) != "[app.bsky.*]" || head["built_at"] == nil {
		t.Errorf("head: %v", head)
	}
	body := getJSON(t, srv.URL+"/collections", 200)
	if body["cursor"] != head["cursor"] {
		t.Errorf("collections: %v", body)
	}
	// Largest first, counting served records only.
	if got, want := fmt.Sprint(body["collections"]), "[map[nsid:x.app.post records:528] map[nsid:x.app.profile records:44] map[nsid:x.app.like records:1]]"; got != want {
		t.Errorf("collections\n got %s\nwant %s", got, want)
	}
	status := getJSON(t, srv.URL+"/alluvium/status", 200)
	if status["records"] != float64(573) || status["collections"] != float64(3) || status["last_build"].(map[string]any)["ok"] != true {
		t.Errorf("status: %v", status)
	}

	// A new snapshot is served as soon as it is published.
	events = append(events, put("did:plc:new", "x.app.like", "1"))
	publish(t, root, events, time.Minute)
	if head := getJSON(t, srv.URL+"/alluvium/head", 200); head["snapshot"] != fmt.Sprint(len(events)) {
		t.Errorf("head after a build: %v", head)
	}
	lines, _ := export(t, srv, "zstd", url.Values{"collection": {"x.app.like"}})
	if uris, _ := records(t, lines); len(uris) != 2 {
		t.Errorf("x.app.like after a build: %v", uris)
	}
}

func TestHealth(t *testing.T) {
	defer func(f func(string) (uint64, error)) { freeSpace = f }(freeSpace)
	freeSpace = func(string) (uint64, error) { return 1 << 40, nil }
	root := t.TempDir()
	srv := newTestServer(t, &Server{Root: root, MaxAge: time.Hour})
	publish(t, root, fixture(), 30*time.Minute)
	if body := getJSON(t, srv.URL+"/alluvium/health", 200); body["ok"] != true || body["age_seconds"].(float64) < 1700 {
		t.Errorf("fresh: %v", body)
	}
	// The age is that of the last event, however recently the build ran.
	publish(t, root, append(fixture(), put("did:plc:new", "x.app.like", "1")), 2*time.Hour)
	if body := getJSON(t, srv.URL+"/alluvium/health", http.StatusServiceUnavailable); body["ok"] != false {
		t.Errorf("stale: %v", body)
	}
}

// Health fails when the disk is running out, however fresh the snapshot,
// and says which problem it has.
func TestHealthDisk(t *testing.T) {
	root := t.TempDir()
	srv := newTestServer(t, &Server{Root: root, MinFree: 1 << 30, MaxAge: time.Hour})
	publish(t, root, fixture(), time.Minute)
	defer func(f func(string) (uint64, error)) { freeSpace = f }(freeSpace)
	for free, want := range map[uint64]string{2 << 30: "", 1 << 30: "", 1<<30 - 1: "low_disk"} {
		freeSpace = func(string) (uint64, error) { return free, nil }
		code := 200
		if want != "" {
			code = 503
		}
		body := getJSON(t, srv.URL+"/alluvium/health", code)
		if problems := fmt.Sprint(body["problems"]); body["ok"] != (want == "") || problems != "["+want+"]" {
			t.Errorf("free %d: %v", free, body)
		}
		if _, public := body["free_bytes"]; public {
			t.Error("health shows free_bytes")
		}
	}
	freeSpace = func(string) (uint64, error) { return 0, errors.New("statfs failed") }
	if body := getJSON(t, srv.URL+"/alluvium/health", 503); fmt.Sprint(body["problems"]) != "[disk_unknown]" {
		t.Errorf("statfs failing: %v", body)
	}
	publish(t, root, append(fixture(), put("did:plc:new", "x.app.like", "1")), 2*time.Hour)
	freeSpace = func(string) (uint64, error) { return 1, nil }
	if body := getJSON(t, srv.URL+"/alluvium/health", 503); fmt.Sprint(body["problems"]) != "[stale low_disk]" {
		t.Errorf("stale and low: %v", body)
	}
	if body := getJSON(t, srv.URL+"/alluvium/status", 200); body["free_bytes"] != float64(1) {
		t.Errorf("status: %v", body["free_bytes"])
	}
}

// bigFixture is one collection large enough that an export of it does not
// fit in socket buffers, and a small one.
func bigFixture() []jetstream.Event {
	var events []jetstream.Event
	for i := range 100_000 {
		events = append(events, put(fmt.Sprintf("did:plc:%06d", i), "x.app.post", "1"))
	}
	return append(events, put("did:plc:000000", "x.app.like", "1"))
}

func request(t *testing.T, srv *httptest.Server, method, encoding, query string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(method, srv.URL+"/export?"+query, nil)
	req.Header.Set("Accept-Encoding", encoding)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func drain(res *http.Response) int {
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode
}

// Large decoded exports are capped; beyond the cap a request waits, then
// gets 503 with Retry-After. zstd, HEAD, small exports and resumes near
// the end are not counted, and a request for an excluded collection is
// answered 400 at once.
func TestDecodedExportCap(t *testing.T) {
	root := t.TempDir()
	publish(t, root, bigFixture(), time.Minute)
	s := &Server{Root: root, MaxDecoded: 1, SmallExport: 1000, QueueWait: 300 * time.Millisecond}
	srv := newTestServer(t, s)

	// An uncompressed export whose client does not read holds the one slot.
	held := request(t, srv, "GET", "gzip", "collection=x.app.post")
	defer func() { _ = held.Body.Close() }()

	for _, enc := range []string{"gzip", "identity"} {
		res := request(t, srv, "GET", enc, "collection=x.app.post")
		if retry := res.Header.Get("Retry-After"); drain(res) != 503 || retry == "" {
			t.Errorf("%s beyond the cap: %d, Retry-After %q", enc, res.StatusCode, retry)
		}
	}
	// Exempt requests do not queue: with QueueWait short, any that waited
	// would have been refused, which the counts below would show.
	for _, tc := range []struct{ method, enc, query string }{
		{"GET", "zstd", "collection=x.app.post"},
		{"HEAD", "gzip", "collection=x.app.post"},
		{"GET", "gzip", "collection=x.app.like"},
		{"GET", "gzip", "collection=x.app.post&after=at://did:plc:099500/x.app.post/1"},
	} {
		if code := drain(request(t, srv, tc.method, tc.enc, tc.query)); code != 200 {
			t.Errorf("%s %s %s: %d", tc.method, tc.enc, tc.query, code)
		}
	}
	if code := drain(request(t, srv, "GET", "gzip", "collection=x.app.post&collection=app.bsky.feed.post")); code != 400 {
		t.Errorf("excluded: %d", code)
	}
	if body := getJSON(t, srv.URL+"/alluvium/status", 200); fmt.Sprint(body["decoded_exports"]) != "map[refused:2 streaming:1 waiting:0]" {
		t.Errorf("status: %v", body["decoded_exports"])
	}

	// A client that goes away frees its slot.
	_ = held.Body.Close()
	deadline := time.Now().Add(5 * time.Second)
	for len(s.decoded) > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if code := drain(request(t, srv, "GET", "gzip", "collection=x.app.post")); code != 200 {
		t.Errorf("after the slot freed: %d", code)
	}
}

// By default only exports of more than 10,000 records count towards the
// cap: medium ones do, so that many slow readers of them cannot add up
// to more memory than the cap allows.
func TestDecodedExportCapThreshold(t *testing.T) {
	root := t.TempDir()
	events := bigFixture()
	for i := range 10_001 {
		events = append(events, put(fmt.Sprintf("did:plc:%06d", i), "x.app.mid", "1"))
	}
	for i := range 10_000 {
		events = append(events, put(fmt.Sprintf("did:plc:%06d", i), "x.app.small", "1"))
	}
	publish(t, root, events, time.Minute)
	srv := newTestServer(t, &Server{Root: root, MaxDecoded: 1, QueueWait: 200 * time.Millisecond})
	held := request(t, srv, "GET", "gzip", "collection=x.app.post")
	defer func() { _ = held.Body.Close() }()
	if code := drain(request(t, srv, "GET", "gzip", "collection=x.app.mid")); code != 503 {
		t.Errorf("10,001 records beyond the cap: %d", code)
	}
	if code := drain(request(t, srv, "GET", "gzip", "collection=x.app.small")); code != 200 {
		t.Errorf("10,000 records beyond the cap: %d", code)
	}
}

// zstd goes only to clients that name it; every other client, gzip-only
// ones included, gets uncompressed lines. HEAD tells the same.
func TestExportEncoding(t *testing.T) {
	root := t.TempDir()
	publish(t, root, fixture(), time.Minute)
	srv := newTestServer(t, &Server{Root: root})
	want, _ := export(t, srv, "zstd", url.Values{"collection": {"x.app.post"}})
	for _, tc := range []struct {
		accept []string
		zstd   bool
	}{
		{[]string{"zstd"}, true},
		{[]string{"gzip, deflate, br, zstd"}, true},
		{[]string{"ZSTD;q=0.5"}, true},
		{[]string{"gzip", "zstd"}, true},
		{nil, false},
		{[]string{"identity"}, false},
		{[]string{"gzip"}, false},
		{[]string{"gzip, deflate, br"}, false},
		{[]string{"*"}, false},
		{[]string{"zstd;q=0"}, false},
		{[]string{"zstd;q=0.000, gzip"}, false},
		{[]string{"zstd;q=nonsense"}, false},
		{[]string{"zstdx"}, false},
	} {
		for _, method := range []string{"GET", "HEAD"} {
			req, _ := http.NewRequest(method, srv.URL+"/export?collection=x.app.post", nil)
			req.Header["Accept-Encoding"] = tc.accept
			if tc.accept == nil {
				// Keep the transport from adding gzip.
				req.Header.Set("Accept-Encoding", "")
			}
			res, err := http.DefaultTransport.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if err != nil || res.StatusCode != 200 {
				t.Fatalf("%s %q: %d %v", method, tc.accept, res.StatusCode, err)
			}
			wantEnc := ""
			if tc.zstd {
				wantEnc = "zstd"
			}
			if got := res.Header.Get("Content-Encoding"); got != wantEnc {
				t.Errorf("%s %q: Content-Encoding %q, want %q", method, tc.accept, got, wantEnc)
			}
			if res.Header.Get("Vary") != "Accept-Encoding" {
				t.Errorf("%s %q: Vary %q", method, tc.accept, res.Header.Get("Vary"))
			}
			if method == "HEAD" {
				continue
			}
			if tc.zstd {
				dec, _ := zstd.NewReader(nil)
				raw, err = dec.DecodeAll(raw, nil)
				dec.Close()
				if err != nil {
					t.Fatalf("%q: %v", tc.accept, err)
				}
			}
			if got := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n"); !slices.Equal(got, want) {
				t.Errorf("%q: %d lines, want %d", tc.accept, len(got), len(want))
			}
		}
	}
}

func TestTokens(t *testing.T) {
	root := t.TempDir()
	publish(t, root, fixture(), time.Minute)
	tokens := filepath.Join(t.TempDir(), "tokens")
	if err := os.WriteFile(tokens, []byte("# callers\nalice secret-a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := newTestServer(t, &Server{Root: root, TokensFile: tokens})
	get := func(path, token string) int {
		req, _ := http.NewRequest("GET", srv.URL+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		return res.StatusCode
	}
	for path, open := range map[string]bool{
		"/export?collection=x.app.like": false, "/alluvium/status": false,
		"/collections": true, "/alluvium/head": true, "/alluvium/health": true,
	} {
		want := http.StatusUnauthorized
		if open {
			want = 200
		}
		if got := get(path, ""); got != want {
			t.Errorf("%s without a token: %d", path, got)
		}
		if got := get(path, "wrong"); got != want {
			t.Errorf("%s with a wrong token: %d", path, got)
		}
		if got := get(path, "secret-a"); got != 200 {
			t.Errorf("%s with a token: %d", path, got)
		}
	}
	status := getJSON(t, srv.URL+"/alluvium/status?token=secret-a", 200)
	if usage := status["exports"].(map[string]any)["alice"].(map[string]any); usage["exports"] != float64(1) || usage["records"] != float64(1) {
		t.Errorf("usage: %v", status["exports"])
	}
}

// Every route may be read from any origin, without credentials, and a
// preflight is answered without reaching the handlers.
func TestCORS(t *testing.T) {
	root := t.TempDir()
	publish(t, root, fixture(), time.Minute)
	srv := newTestServer(t, &Server{Root: root})
	for _, path := range []string{"/export?collection=x.app.like", "/collections", "/alluvium/head", "/alluvium/health", "/alluvium/status", "/"} {
		req, _ := http.NewRequest("GET", srv.URL+path, nil)
		req.Header.Set("Origin", "https://app.example")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = drain(res)
		if res.StatusCode != 200 || res.Header.Get("Access-Control-Allow-Origin") != "*" || res.Header.Get("Access-Control-Allow-Credentials") != "" {
			t.Errorf("%s: %d %v", path, res.StatusCode, res.Header)
		}
		if exp := res.Header.Get("Access-Control-Expose-Headers"); !strings.Contains(exp, "Alluvium-Time-Us") || !strings.Contains(exp, "Retry-After") {
			t.Errorf("%s: exposes %q", path, exp)
		}
	}
	req, _ := http.NewRequest("OPTIONS", srv.URL+"/export?collection=x.app.like", nil)
	req.Header.Set("Origin", "https://app.example")
	req.Header.Set("Access-Control-Request-Method", "GET")
	req.Header.Set("Access-Control-Request-Headers", "authorization, x-custom")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = drain(res)
	h := res.Header
	if res.StatusCode != 204 || h.Get("Access-Control-Allow-Origin") != "*" || h.Get("Access-Control-Allow-Methods") != "GET, HEAD" || h.Get("Access-Control-Allow-Headers") != "authorization, x-custom" {
		t.Errorf("preflight: %d %v", res.StatusCode, h)
	}
	if code := drain(request(t, srv, "GET", "", "")); code != 400 {
		t.Errorf("export without collection: %d", code)
	}
	res, err = http.Get(srv.URL + "/subscribe")
	if err != nil {
		t.Fatal(err)
	}
	if drain(res) != 404 {
		t.Errorf("/subscribe: %d", res.StatusCode)
	}
}
