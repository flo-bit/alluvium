package server

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/flo-bit/alluvium/internal/snapshot"
)

const maxExportCollections = 100

// part is what an export sends of one collection: lines, the tail of the
// frame a resumed export starts inside, and then every frame from one on.
type part struct {
	file    *snapshot.File
	lines   []byte
	from    int
	records uint64
}

// open prepares a collection for export. after, when it names a record of
// this collection, is the last record the client has.
func open(snap *snapshot.Snapshot, c snapshot.Collection, after *snapshot.Key) (*part, error) {
	f, err := snapshot.OpenFile(snap.DataPath(c), snap.Split())
	if err != nil {
		return nil, err
	}
	// The end line's count comes from the index; it must be the manifest's.
	if n := f.Records(0); n != c.Records {
		_ = f.Close()
		return nil, fmt.Errorf("index of %s lists %d records, the manifest %d", c.NSID, n, c.Records)
	}
	p := &part{file: f}
	if after != nil && after.Collection == c.NSID {
		// The record, if it still exists, is in the last frame that
		// starts at or before it. Skip that frame's lines up to it.
		if i := f.Find(after.DID, after.Rkey); i >= 0 {
			lines, err := f.Lines(i)
			if err != nil {
				_ = f.Close()
				return nil, err
			}
			for len(lines) > 0 {
				_, did, rkey, rest, err := snapshot.NextLine(lines)
				if err != nil {
					_ = f.Close()
					return nil, err
				}
				if c := strings.Compare(string(did), after.DID); c > 0 || c == 0 && string(rkey) > after.Rkey {
					break
				}
				lines = rest
			}
			p.lines, p.from = lines, i+1
			p.records = uint64(strings.Count(string(lines), "\n"))
		}
	}
	p.records += f.Records(p.from)
	return p, nil
}

// countingWriter counts what an export sends, and gives each write a
// deadline: a client that stops reading would otherwise hold its snapshot,
// and the disk under it, for as long as it keeps the connection open.
type countingWriter struct {
	w       io.Writer
	rc      *http.ResponseController
	timeout time.Duration
	n       uint64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	if c.rc != nil {
		_ = c.rc.SetWriteDeadline(time.Now().Add(c.timeout))
	}
	n, err := c.w.Write(p)
	c.n += uint64(n)
	return n, err
}

// handleExport streams every record of the requested collections as
// newline-delimited JSON, collections in order and records in key order,
// then one end line:
//
//	{"end":true,"cursor":N,"time_us":T,"records":M}
//
// N is a cursor on the source Jetstream: subscribe from it to continue
// live. T is when that event was witnessed; any Jetstream instance can be
// followed from a little before T instead. A response without the end
// line was cut short; resume with ?after=<uri of the last record
// received> and keep the first response's cursor.
//
// Records are stored as zstd frames. A client that accepts zstd is sent
// them as they are, as a content coding or as the body (see below); any
// other client gets them decoded, uncompressed.
// There is no gzip: compressing on the fly cost about a core per export.
func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	name, ok := s.caller(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	collections := q["collection"]
	if len(collections) == 0 {
		writeError(w, http.StatusBadRequest, "InvalidRequest", "at least one collection is required")
		return
	}
	if len(collections) > maxExportCollections {
		writeError(w, http.StatusBadRequest, "InvalidRequest", fmt.Sprintf("at most %d collections per request", maxExportCollections))
		return
	}
	sort.Strings(collections)
	for i, c := range collections {
		if !isNSID(c) || (i > 0 && c == collections[i-1]) {
			writeError(w, http.StatusBadRequest, "InvalidRequest", "collections must be distinct exact NSIDs")
			return
		}
	}
	var after *snapshot.Key
	if uri := q.Get("after"); uri != "" {
		k, err := snapshot.ParseURI(uri)
		if err != nil {
			writeError(w, http.StatusBadRequest, "InvalidRequest", "after must be the AT URI of a record")
			return
		}
		after = &k
	}
	snap, ok := s.serving(w)
	if !ok {
		return
	}
	// An excluded collection is refused rather than exported empty: a
	// client must not take it for a collection without records.
	for _, c := range collections {
		if snapshot.Excluded(snap.Manifest.Excludes, c) {
			writeError(w, http.StatusBadRequest, "CollectionExcluded",
				fmt.Sprintf("%s is not carried by this host; see excludes in /alluvium/head", c))
			return
		}
	}

	// Hold the snapshot and open every index first: the response is then
	// one snapshot's records even if a build replaces it meanwhile.
	release, err := snap.Hold()
	if err != nil {
		s.Logger.Warn("export", "snapshot", snap.ID, "err", err)
		writeError(w, http.StatusServiceUnavailable, "SnapshotUnavailable", "the snapshot is being replaced; retry")
		return
	}
	defer release()
	var parts []*part
	defer func() {
		for _, p := range parts {
			_ = p.file.Close()
		}
	}()
	var records uint64
	for _, nsid := range collections {
		c, found := snap.Collection(nsid)
		if !found || c.Records == 0 || (after != nil && nsid < after.Collection) {
			continue
		}
		p, err := open(snap, c, after)
		if err != nil {
			s.Logger.Error("export", "collection", nsid, "snapshot", snap.ID, "err", err)
			writeError(w, http.StatusInternalServerError, "InternalError", "export unavailable")
			return
		}
		parts = append(parts, p)
		records += p.records
	}
	// zstd comes as a content coding (Accept-Encoding: zstd), which
	// browsers and curl decode, or as the body itself (Accept:
	// application/zstd), for clients that decode frame by frame: Node's
	// fetch decodes a zstd coding but can stop after the first frame
	// without an error.
	raw := accepts(r.Header.Values("Accept"), "application/zstd")
	decoded := !raw && !accepts(r.Header.Values("Accept-Encoding"), "zstd")
	if decoded && r.Method != http.MethodHead && records > s.SmallExport {
		release, ok := s.admit(w, r, name, collections)
		if !ok {
			return
		}
		defer release()
	}
	m := snap.Manifest
	end := fmt.Appendf(nil, `{"end":true,"cursor":%d,"time_us":%d,"records":%d}`+"\n", m.Cursor, m.TimeUS, records)

	start := time.Now()
	h := w.Header()
	h.Set("Content-Type", "application/x-ndjson")
	if raw {
		h.Set("Content-Type", "application/zstd")
	}
	h.Set("Alluvium-Cursor", fmt.Sprint(m.Cursor))
	h.Set("Alluvium-Time-Us", fmt.Sprint(m.TimeUS))
	h.Set("Alluvium-Snapshot", snap.ID)
	h.Set("Cache-Control", "no-store")
	h.Set("Vary", "Accept, Accept-Encoding")

	counted := &countingWriter{w: w, rc: http.NewResponseController(w), timeout: s.WriteTimeout}
	if !decoded && !raw {
		h.Set("Content-Encoding", "zstd")
	}
	switch {
	case r.Method == http.MethodHead:
	case !decoded:
		err = sendFrames(counted, parts, end)
	default:
		err = sendLines(counted, parts, end)
	}

	s.mu.Lock()
	u := s.usage[name]
	if u == nil {
		u = &Usage{}
		s.usage[name] = u
	}
	u.Exports++
	u.Records += records
	u.Bytes += counted.n
	u.Last = time.Now().UTC()
	s.mu.Unlock()

	s.Logger.Info("export",
		"caller", name, "collections", collections, "snapshot", snap.ID, "records", records,
		"bytes", counted.n, "duration", time.Since(start).String(),
		"complete", err == nil, "err", err)
}

// sendFrames writes the stored frames untouched. Only lines that are not
// a whole frame are compressed here: the tail of a resumed frame and the
// end line.
func sendFrames(w io.Writer, parts []*part, end []byte) error {
	for _, p := range parts {
		if len(p.lines) > 0 {
			if _, err := w.Write(snapshot.Compress(p.lines)); err != nil {
				return err
			}
		}
		if err := copyFrom(w, p); err != nil {
			return err
		}
	}
	_, err := w.Write(snapshot.Compress(end))
	return err
}

// admit takes a slot for a large decoded export, waiting up to QueueWait.
// ok=false means the response is written; otherwise release frees the
// slot.
func (s *Server) admit(w http.ResponseWriter, r *http.Request, name string, collections []string) (release func(), ok bool) {
	if s.decoded == nil {
		return func() {}, true
	}
	release = func() { <-s.decoded }
	select {
	case s.decoded <- struct{}{}:
		return release, true
	default:
	}
	s.waiting.Add(1)
	defer s.waiting.Add(-1)
	timer := time.NewTimer(s.QueueWait)
	defer timer.Stop()
	select {
	case s.decoded <- struct{}{}:
		return release, true
	case <-timer.C:
		s.busy.Add(1)
		s.Logger.Warn("export refused: busy", "caller", name, "collections", collections, "streaming", len(s.decoded))
		w.Header().Set("Retry-After", "30")
		writeError(w, http.StatusServiceUnavailable, "Busy",
			"too many large uncompressed exports at once; retry, or ask for zstd")
		return nil, false
	case <-r.Context().Done():
		return nil, false
	}
}

// sendLines decodes the stored frames and writes their lines. Decoding
// runs at about 700 MB/s of JSON per core on the production box, faster
// than the network can take it, so it needs no CPU limit of its own.
func sendLines(w io.Writer, parts []*part, end []byte) error {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return err
	}
	defer dec.Close()
	var raw, text []byte
	for _, p := range parts {
		if _, err := w.Write(p.lines); err != nil {
			return err
		}
		for i := p.from; i < len(p.file.Frames); i++ {
			if raw, err = p.file.ReadFrame(i, raw); err != nil {
				return err
			}
			if text, err = dec.DecodeAll(raw, text[:0]); err != nil {
				return err
			}
			if _, err := w.Write(text); err != nil {
				return err
			}
		}
	}
	_, err = w.Write(end)
	return err
}

// accepts reports whether an Accept or Accept-Encoding header lists
// value with a weight above zero. Wildcards do not count: zstd goes only
// to clients that name it.
func accepts(values []string, value string) bool {
	for _, v := range values {
		for _, item := range strings.Split(v, ",") {
			name, params, _ := strings.Cut(item, ";")
			if !strings.EqualFold(strings.TrimSpace(name), value) {
				continue
			}
			weight := 1.0
			for _, param := range strings.Split(params, ";") {
				if k, q, ok := strings.Cut(strings.TrimSpace(param), "="); ok && strings.EqualFold(strings.TrimSpace(k), "q") {
					var err error
					if weight, err = strconv.ParseFloat(strings.TrimSpace(q), 64); err != nil {
						weight = 0
					}
				}
			}
			return weight > 0
		}
	}
	return false
}

// copyFrom writes a part's stored frames.
func copyFrom(w io.Writer, p *part) error {
	r := p.file.From(p.from)
	defer closeReader(r)
	_, err := io.Copy(w, r)
	return err
}

// closeReader releases the frame file a split collection's reader has
// open, when the export ends before it does.
func closeReader(r io.Reader) {
	if c, ok := r.(io.Closer); ok {
		_ = c.Close()
	}
}

// isNSID reports whether s has the form of an NSID: at least three segments
// of letters, digits and hyphens, separated by dots. Nothing else can name
// a collection, so anything else is a mistake in the request, not an empty
// collection.
func isNSID(s string) bool {
	if len(s) > 317 {
		return false
	}
	segments, length := 1, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '.':
			if length == 0 {
				return false
			}
			segments, length = segments+1, 0
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-':
			if length++; length > 63 {
				return false
			}
		default:
			return false
		}
	}
	return length > 0 && segments >= 3
}
