package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func getCollections(t *testing.T, srv *httptest.Server, method string, header map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, srv.URL+"/collections", nil)
	// Setting the header also stops the transport from asking for gzip.
	req.Header.Set("Accept-Encoding", "")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, body
}

func unzstd(t *testing.T, b []byte) []byte {
	t.Helper()
	dec, _ := zstd.NewReader(nil)
	defer dec.Close()
	out, err := dec.DecodeAll(b, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// /collections is zstd for clients that name it in Accept-Encoding, by the
// rule /export uses, and plain JSON for everyone else; both carry the same
// JSON, a length, an ETag per encoding and a minute of caching.
func TestCollectionsEncoding(t *testing.T) {
	root := t.TempDir()
	publish(t, root, fixture(), time.Minute)
	srv := newTestServer(t, &Server{Root: root})

	res, plain := getCollections(t, srv, "GET", nil)
	if res.StatusCode != 200 || res.Header.Get("Content-Encoding") != "" || res.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("plain: %d %v", res.StatusCode, res.Header)
	}
	var body map[string]any
	if err := json.Unmarshal(plain, &body); err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(body["collections"]), "[map[nsid:x.app.post records:528] map[nsid:x.app.profile records:44] map[nsid:x.app.like records:1]]"; got != want {
		t.Errorf("collections\n got %s\nwant %s", got, want)
	}
	if !strings.HasSuffix(string(plain), "}\n") {
		t.Errorf("plain body does not end with a newline, as writeJSON's did")
	}
	plainTag := res.Header.Get("ETag")
	for name, h := range map[string]string{
		"Content-Length": strconv.Itoa(len(plain)), "Cache-Control": "public, max-age=60",
		"Vary": "Accept-Encoding", "Access-Control-Allow-Origin": "*",
	} {
		if got := res.Header.Get(name); got != h {
			t.Errorf("plain %s: %q, want %q", name, got, h)
		}
	}
	if !strings.HasPrefix(plainTag, `"`+fmt.Sprint(body["snapshot"])+"-") {
		t.Errorf("ETag %s is not derived from snapshot %v", plainTag, body["snapshot"])
	}

	for _, enc := range []string{"zstd", "gzip, deflate, br, zstd", "zstd;q=0.5"} {
		res, raw := getCollections(t, srv, "GET", map[string]string{"Accept-Encoding": enc})
		if res.Header.Get("Content-Encoding") != "zstd" || res.Header.Get("Content-Length") != strconv.Itoa(len(raw)) {
			t.Errorf("%q: %v", enc, res.Header)
			continue
		}
		if len(raw) >= len(plain) {
			t.Errorf("%q: zstd body of %d bytes, plain %d", enc, len(raw), len(plain))
		}
		if got := unzstd(t, raw); string(got) != string(plain) {
			t.Errorf("%q: decodes to other bytes than the plain body", enc)
		}
		if tag := res.Header.Get("ETag"); tag == plainTag || !strings.HasPrefix(tag, strings.TrimSuffix(plainTag, `"`)) {
			t.Errorf("%q: ETag %s beside plain %s", enc, tag, plainTag)
		}
	}
	for _, enc := range []string{"gzip", "identity", "*", "zstd;q=0", "br, gzip"} {
		res, got := getCollections(t, srv, "GET", map[string]string{"Accept-Encoding": enc})
		if res.Header.Get("Content-Encoding") != "" || string(got) != string(plain) || res.Header.Get("ETag") != plainTag {
			t.Errorf("%q: %v, %d bytes", enc, res.Header, len(got))
		}
	}

	// HEAD: the same headers, no body.
	for _, enc := range []string{"", "zstd"} {
		_, want := getCollections(t, srv, "GET", map[string]string{"Accept-Encoding": enc})
		res, got := getCollections(t, srv, "HEAD", map[string]string{"Accept-Encoding": enc})
		if res.StatusCode != 200 || len(got) != 0 || res.Header.Get("Content-Length") != strconv.Itoa(len(want)) || res.Header.Get("ETag") == "" {
			t.Errorf("HEAD %q: %d %v, %d bytes", enc, res.StatusCode, res.Header, len(got))
		}
	}
}

// A client that has the list revalidates it with If-None-Match and gets 304
// until a build publishes a new snapshot.
func TestCollectionsNotModified(t *testing.T) {
	root := t.TempDir()
	events := fixture()
	publish(t, root, events, time.Minute)
	srv := newTestServer(t, &Server{Root: root})

	for _, enc := range []string{"", "zstd"} {
		res, _ := getCollections(t, srv, "GET", map[string]string{"Accept-Encoding": enc})
		tag := res.Header.Get("ETag")
		for _, inm := range []string{tag, "W/" + tag, `"other", ` + tag, "*"} {
			for _, method := range []string{"GET", "HEAD"} {
				res, body := getCollections(t, srv, method, map[string]string{"Accept-Encoding": enc, "If-None-Match": inm})
				if res.StatusCode != http.StatusNotModified || len(body) != 0 || res.Header.Get("ETag") != tag ||
					res.Header.Get("Cache-Control") != "public, max-age=60" || res.Header.Get("Access-Control-Allow-Origin") != "*" {
					t.Errorf("%q %s If-None-Match %s: %d %v", enc, method, inm, res.StatusCode, res.Header)
				}
			}
		}
		// The other encoding's tag does not match.
		other := "zstd"
		if enc == "zstd" {
			other = ""
		}
		if res, _ := getCollections(t, srv, "GET", map[string]string{"Accept-Encoding": other, "If-None-Match": tag}); res.StatusCode != 200 {
			t.Errorf("%q tag sent with %q: %d", enc, other, res.StatusCode)
		}
	}

	res, _ := getCollections(t, srv, "GET", nil)
	tag := res.Header.Get("ETag")
	publish(t, root, append(events, put("did:plc:new", "x.app.like", "1")), time.Minute)
	res, body := getCollections(t, srv, "GET", map[string]string{"If-None-Match": tag})
	if res.StatusCode != 200 || res.Header.Get("ETag") == tag || !strings.Contains(string(body), `"records":2`) {
		t.Errorf("after a build: %d %v %s", res.StatusCode, res.Header, body)
	}
}

// When a build publishes a new snapshot, the list follows it, and every
// request during the switch gets one snapshot's list, whole.
func TestCollectionsSwitch(t *testing.T) {
	root := t.TempDir()
	events := fixture()
	publish(t, root, events, time.Minute)
	srv := newTestServer(t, &Server{Root: root})

	check := func(enc string) (snapshot string) {
		res, raw := getCollections(t, srv, "GET", map[string]string{"Accept-Encoding": enc})
		if res.StatusCode != 200 {
			t.Errorf("%q: %d", enc, res.StatusCode)
			return ""
		}
		if enc == "zstd" {
			raw = unzstd(t, raw)
		}
		var body struct {
			Snapshot    string `json:"snapshot"`
			Cursor      uint64 `json:"cursor"`
			Collections []struct {
				NSID    string `json:"nsid"`
				Records uint64 `json:"records"`
			} `json:"collections"`
		}
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("%q: %v", enc, err)
			return ""
		}
		// The fixture's like count tells the snapshot: 1 before, 2 after.
		likes := map[string]uint64{fmt.Sprint(len(events)): 1, fmt.Sprint(len(events) + 1): 2}
		var got uint64
		for _, c := range body.Collections {
			if c.NSID == "x.app.like" {
				got = c.Records
			}
		}
		if want, ok := likes[body.Snapshot]; !ok || got != want || fmt.Sprint(body.Cursor) != body.Snapshot ||
			!strings.HasPrefix(res.Header.Get("ETag"), `"`+body.Snapshot+"-") {
			t.Errorf("%q: snapshot %s, cursor %d, %d likes, ETag %s", enc, body.Snapshot, body.Cursor, got, res.Header.Get("ETag"))
		}
		return body.Snapshot
	}
	if got := check(""); got != fmt.Sprint(len(events)) {
		t.Fatalf("before: snapshot %s", got)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			enc := []string{"", "zstd"}[i%2]
			for {
				select {
				case <-stop:
					return
				default:
					check(enc)
				}
			}
		}()
	}
	publish(t, root, append(events, put("did:plc:new", "x.app.like", "1")), time.Minute)
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	for _, enc := range []string{"", "zstd"} {
		if got := check(enc); got != fmt.Sprint(len(events)+1) {
			t.Errorf("%q after the build: snapshot %s", enc, got)
		}
	}
}

func TestRobots(t *testing.T) {
	srv := newTestServer(t, &Server{Root: t.TempDir()})
	res, err := http.Get(srv.URL + "/robots.txt")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if got, want := string(body), "User-agent: *\nDisallow: /export\nDisallow: /collections\n"; got != want {
		t.Errorf("robots.txt: %q, want %q", got, want)
	}
}
