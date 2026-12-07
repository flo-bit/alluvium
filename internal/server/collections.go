package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/flo-bit/alluvium/internal/snapshot"
)

// collectionsDoc is the /collections response of one snapshot, built once
// and served to every request: the list holds every collection, about
// 2.6 MB of JSON on the public instance, and encoding it per request cost
// 60 ms of CPU and a copy of the body for each client still reading.
type collectionsDoc struct {
	snap  *snapshot.Snapshot
	plain []byte
	zstd  []byte
	etag  string // of plain; zstd's adds "-zstd"
}

// collections returns snap's document, building it the first time it is
// asked for. A build that publishes a new snapshot leaves the old document
// in place until a request sees the new snapshot; each request is answered
// from the document of the snapshot it got, whole.
func (s *Server) collections(snap *snapshot.Snapshot) (*collectionsDoc, error) {
	if d := s.collDoc.Load(); d != nil && d.snap == snap {
		return d, nil
	}
	s.collMu.Lock()
	defer s.collMu.Unlock()
	if d := s.collDoc.Load(); d != nil && d.snap == snap {
		return d, nil
	}
	d, err := buildCollections(snap)
	if err != nil {
		return nil, err
	}
	// Two snapshots may be in flight across a publish; keep the newer.
	if old := s.collDoc.Load(); old == nil || old.snap.Manifest.Cursor <= snap.Manifest.Cursor {
		s.collDoc.Store(d)
	}
	return d, nil
}

func buildCollections(snap *snapshot.Snapshot) (*collectionsDoc, error) {
	type count struct {
		NSID    string `json:"nsid"`
		Records uint64 `json:"records"`
	}
	counts := []count{}
	for _, c := range snap.Manifest.Collections {
		if c.Records > 0 {
			counts = append(counts, count{c.NSID, c.Records})
		}
	}
	// Largest first; the manifest's NSID order breaks ties.
	sort.SliceStable(counts, func(i, j int) bool { return counts[i].Records > counts[j].Records })
	body := head(snap)
	body["collections"] = counts
	// The same encoder as writeJSON, so the bytes are what they were when
	// the list was encoded per request.
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(body); err != nil {
		return nil, err
	}
	plain := buf.Bytes()
	sum := sha256.Sum256(plain)
	return &collectionsDoc{
		snap:  snap,
		plain: plain,
		zstd:  snapshot.Compress(plain),
		etag:  snap.ID + "-" + hex.EncodeToString(sum[:6]),
	}, nil
}

// handleCollections serves the snapshot's collection list: zstd to clients
// that name it in Accept-Encoding, as /export does, and plain JSON to the
// rest. Both are cacheable for a minute and revalidate by ETag.
func (s *Server) handleCollections(w http.ResponseWriter, r *http.Request) {
	snap, ok := s.serving(w)
	if !ok {
		return
	}
	d, err := s.collections(snap)
	if err != nil {
		s.Logger.Error("collections list", "err", err)
		writeError(w, http.StatusInternalServerError, "InternalError", "the collection list could not be built")
		return
	}
	body, etag := d.plain, `"`+d.etag+`"`
	zst := accepts(r.Header.Values("Accept-Encoding"), "zstd")
	if zst {
		body, etag = d.zstd, `"`+d.etag+`-zstd"`
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "public, max-age=60")
	h.Set("Vary", "Accept-Encoding")
	h.Set("ETag", etag)
	if zst {
		h.Set("Content-Encoding", "zstd")
	}
	if noneMatch(r.Header.Values("If-None-Match"), etag) {
		h.Del("Content-Type")
		h.Del("Content-Encoding")
		w.WriteHeader(http.StatusNotModified)
		return
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

// noneMatch reports whether an If-None-Match header names etag or "*",
// comparing weakly as RFC 9110 asks: W/ is ignored.
func noneMatch(values []string, etag string) bool {
	for _, v := range values {
		for _, tag := range strings.Split(v, ",") {
			tag = strings.TrimPrefix(strings.TrimSpace(tag), "W/")
			if tag == "*" || tag == etag {
				return true
			}
		}
	}
	return false
}
