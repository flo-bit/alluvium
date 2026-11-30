package snapshot

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// A collection is a sequence of independent zstd frames. Each frame holds
// whole export lines in key order, every line ended by a newline. The
// concatenation of any run of frames is a valid zstd stream, so an export
// sends frames as they are stored. A collection's frames are one file, or,
// split (format 2), a file each; see Writer.
//
// Frame boundaries are content-defined: a frame ends after a record chosen
// by a hash of its key, within a minimum and a maximum size. Where a frame
// ends therefore depends only on the records around it, so a build that
// changes one record re-encodes the frames near it and copies the rest,
// and still writes the same bytes as a build from scratch.
var (
	frameMin = 256 << 10 // no boundary before this many bytes
	frameAvg = 768 << 10 // expected bytes from frameMin to the boundary
	frameMax = 4 << 20   // always a boundary at this many bytes
)

// ShrinkFramesForTest makes frames a few kilobytes long, so that small
// test data spans many, and returns a function that restores their size.
func ShrinkFramesForTest() (restore func()) {
	min, avg, max := frameMin, frameAvg, frameMax
	frameMin, frameAvg, frameMax = 2<<10, 6<<10, 32<<10
	return func() { frameMin, frameAvg, frameMax = min, avg, max }
}

// Frames are written with one pure-Go encoder at a fixed level, one frame
// per call, so the same lines always compress to the same bytes on every
// platform. Both are safe for concurrent use.
var (
	encoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
	decoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
)

// Compress returns b as one zstd frame.
func Compress(b []byte) []byte { return encoder.EncodeAll(b, nil) }

// Frame locates one frame of a collection file.
type Frame struct {
	Offset  int64 `json:"offset"`
	Length  int64 `json:"length"`
	Records int   `json:"records"`
	// DID and Rkey are the key of the frame's first record.
	DID  string `json:"did"`
	Rkey string `json:"rkey"`
}

// endsFrame reports whether a boundary follows the record with this key
// and line length, once the frame has reached frameMin. The chance grows
// with the line's length, so frames average the same size whether a
// collection's records are small or large.
func endsFrame(did, rkey []byte, lineLen int) bool {
	h := uint64(14695981039346656037) // FNV-1a, then a finalizer to mix the high bits
	for i := 0; i < len(did); i++ {
		h = (h ^ uint64(did[i])) * 1099511628211
	}
	h *= 1099511628211
	for i := 0; i < len(rkey); i++ {
		h = (h ^ uint64(rkey[i])) * 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h/uint64(lineLen+1) < math.MaxUint64/uint64(frameAvg)
}

// Writer writes one collection's data or hidden records and its index.
// A split collection stores each frame in a file of its own,
// <base>-<n>.zst, so that a build hard-links the frames it keeps instead
// of copying them; otherwise the frames are one file, <base>.zst, as in
// format 1. The index is <base>.idx. A writer that receives no records
// leaves nothing behind.
type Writer struct {
	path   string // <base>.zst
	split  bool
	f      *os.File // the one file of a collection that is not split
	w      *bufio.Writer
	offset int64
	frames []Frame

	pending   []byte
	n         int
	did, rkey string // key of the first pending record

	// Records and Bytes total what the collection holds. Encoded and
	// Copied count frames compressed here and frames taken over from Copy.
	// Written counts the bytes written; the rest were hard-linked.
	Records uint64
	Bytes   int64
	Encoded int
	Copied  int
	Written int64
}

// NewWriter writes the collection at path (<base>.zst), split or not.
func NewWriter(path string, split bool) *Writer { return &Writer{path: path, split: split} }

// Add appends a record. Records must arrive in key order.
func (w *Writer) Add(did, rkey, line []byte) error {
	if w.n == 0 {
		w.did, w.rkey = string(did), string(rkey)
	}
	w.pending = append(append(w.pending, line...), '\n')
	w.n++
	if len(w.pending) >= frameMax || (len(w.pending) >= frameMin && endsFrame(did, rkey, len(line))) {
		return w.flush()
	}
	return nil
}

// AtBoundary reports whether the last record added ended a frame, so the
// next frame starts with the next record.
func (w *Writer) AtBoundary() bool { return w.n == 0 }

func (w *Writer) flush() error {
	if w.n == 0 {
		return nil
	}
	frame := Compress(w.pending)
	fr := Frame{Records: w.n, DID: w.did, Rkey: w.rkey, Length: int64(len(frame))}
	w.pending, w.n = w.pending[:0], 0
	w.Encoded++
	return w.write(fr, frame)
}

// Copy appends frame i of src as it is. That is only correct when the
// writer is at a boundary and the frame holds exactly the records Add
// would have received next; if it is the last frame of src, which ended
// with the file instead of at a chosen record, no record may follow it
// here either. Add would then have written the same bytes.
//
// From a split collection into a split one, the frame is hard-linked.
func (w *Writer) Copy(src *File, i int) error {
	if !w.AtBoundary() {
		return errors.New("snapshot: frame copied into the middle of a frame")
	}
	w.Copied++
	fr := src.Frames[i]
	if w.split && src.split {
		if err := os.Link(src.framePath(i), framePath(w.path, len(w.frames))); err != nil {
			return err
		}
		w.add(fr)
		return nil
	}
	raw, err := src.Frame(i)
	if err != nil {
		return err
	}
	return w.write(fr, raw)
}

func (w *Writer) write(fr Frame, raw []byte) error {
	if w.split {
		if err := os.WriteFile(framePath(w.path, len(w.frames)), raw, 0o644); err != nil {
			return err
		}
	} else {
		if w.f == nil {
			f, err := os.Create(w.path)
			if err != nil {
				return err
			}
			w.f, w.w = f, bufio.NewWriterSize(f, 1<<20)
		}
		if _, err := w.w.Write(raw); err != nil {
			return err
		}
	}
	w.Written += int64(len(raw))
	w.add(fr)
	return nil
}

func (w *Writer) add(fr Frame) {
	fr.Offset = w.offset
	if w.split {
		// Each frame is a file of its own; offsets would only make
		// otherwise equal indexes differ.
		fr.Offset = 0
	}
	w.frames = append(w.frames, fr)
	w.offset += fr.Length
	w.Bytes += fr.Length
	w.Records += uint64(fr.Records)
}

// Close ends the last frame and writes the index.
func (w *Writer) Close() error {
	if err := w.flush(); err != nil || len(w.frames) == 0 {
		return err
	}
	if w.f != nil {
		if err := errors.Join(w.w.Flush(), w.f.Close()); err != nil {
			return err
		}
	}
	return writeIndex(IndexPath(w.path), w.frames)
}

// Abort closes the file without finishing it.
func (w *Writer) Abort() {
	if w.f != nil {
		_ = w.f.Close()
	}
}

// framePath is the file of frame i of the split collection at path
// (<base>.zst): <base>-<i>.zst.
func framePath(path string, i int) string {
	return fmt.Sprintf("%s-%06d.zst", strings.TrimSuffix(path, ".zst"), i)
}

// LinkFiles hard-links every file of the collection at from to the same
// collection at to, after checking the index (see readIndex), and returns
// the bytes of its frames. Any file missing is an error.
func LinkFiles(from, to string, split bool) (int64, error) {
	frames, err := readIndex(IndexPath(from))
	if err != nil {
		return 0, err
	}
	src, dst := []string{IndexPath(from)}, []string{IndexPath(to)}
	var bytes int64
	for i, fr := range frames {
		bytes += fr.Length
		if split {
			src, dst = append(src, framePath(from, i)), append(dst, framePath(to, i))
		}
	}
	if !split {
		src, dst = append(src, from), append(dst, to)
	}
	for i := range src {
		if err := os.Link(src[i], dst[i]); err != nil {
			return 0, err
		}
	}
	return bytes, nil
}

// IndexPath is the index of the collection at path (<base>.zst).
func IndexPath(path string) string { return strings.TrimSuffix(path, ".zst") + ".idx" }

func writeIndex(path string, frames []Frame) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, fr := range frames {
		if err := enc.Encode(fr); err != nil {
			return err
		}
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// readIndex reads an index and checks what can be checked without the
// frames: it is not empty, every frame has bytes and records, and the
// frames' first keys ascend.
func readIndex(path string) ([]Frame, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var frames []Frame
	dec := json.NewDecoder(bytes.NewReader(raw))
	for dec.More() {
		var fr Frame
		if err := dec.Decode(&fr); err != nil {
			return nil, fmt.Errorf("snapshot: %s: %w", path, err)
		}
		if fr.Length <= 0 || fr.Records <= 0 || fr.Offset < 0 {
			return nil, fmt.Errorf("snapshot: %s: frame %d has %d bytes and %d records", path, len(frames), fr.Length, fr.Records)
		}
		if n := len(frames); n > 0 && cmp.Or(strings.Compare(frames[n-1].DID, fr.DID), strings.Compare(frames[n-1].Rkey, fr.Rkey)) >= 0 {
			return nil, fmt.Errorf("snapshot: %s: frame %d does not follow frame %d", path, n, n-1)
		}
		frames = append(frames, fr)
	}
	if len(frames) == 0 {
		return nil, fmt.Errorf("snapshot: %s lists no frames", path)
	}
	return frames, nil
}

// File reads a collection through its index.
type File struct {
	Frames []Frame
	path   string
	split  bool
	f      *os.File // the one file of a collection that is not split
}

// OpenFile opens the collection at path (<base>.zst), split or not. A
// split collection's frame files are opened as they are read.
func OpenFile(path string, split bool) (*File, error) {
	frames, err := readIndex(IndexPath(path))
	if err != nil {
		return nil, err
	}
	f := &File{Frames: frames, path: path, split: split}
	if !split {
		if f.f, err = os.Open(path); err != nil {
			return nil, err
		}
	}
	return f, nil
}

func (f *File) Close() error {
	if f.f != nil {
		return f.f.Close()
	}
	return nil
}

func (f *File) framePath(i int) string { return framePath(f.path, i) }

// Frame returns the stored bytes of frame i.
func (f *File) Frame(i int) ([]byte, error) { return f.ReadFrame(i, nil) }

// ReadFrame returns the stored bytes of frame i, in buf if it is large
// enough.
func (f *File) ReadFrame(i int, buf []byte) ([]byte, error) {
	length := f.Frames[i].Length
	if int64(cap(buf)) < length+1 {
		buf = make([]byte, length+1)
	}
	if !f.split {
		_, err := f.f.ReadAt(buf[:length], f.Frames[i].Offset)
		return buf[:length], err
	}
	return readExactly(f.framePath(i), buf[:length+1], length)
}

// Lines returns the decoded lines of frame i, each ended by a newline.
func (f *File) Lines(i int) ([]byte, error) {
	raw, err := f.Frame(i)
	if err != nil {
		return nil, err
	}
	return decoder.DecodeAll(raw, nil)
}

// From returns the stored bytes from frame i to the end: a zstd stream of
// whole frames, the same bytes whether the collection is split or not.
func (f *File) From(i int) io.Reader {
	if i >= len(f.Frames) {
		return strings.NewReader("")
	}
	if !f.split {
		last := f.Frames[len(f.Frames)-1]
		start := f.Frames[i].Offset
		return io.NewSectionReader(f.f, start, last.Offset+last.Length-start)
	}
	return &frameReader{f: f, next: i}
}

// frameReader reads a split collection's frame files in order, one open
// at a time.
type frameReader struct {
	f    *File
	next int
	cur  *os.File
	left int64 // bytes of the open frame not read yet
}

func (r *frameReader) Read(p []byte) (int, error) {
	for {
		if r.cur == nil {
			if r.next >= len(r.f.Frames) {
				return 0, io.EOF
			}
			cur, err := os.Open(r.f.framePath(r.next))
			if err != nil {
				return 0, err
			}
			r.cur, r.left = cur, r.f.Frames[r.next].Length
			r.next++
		}
		n, err := r.cur.Read(p)
		r.left -= int64(n)
		if r.left < 0 {
			return n, fmt.Errorf("snapshot: %s is longer than its index says", r.cur.Name())
		}
		if err == io.EOF {
			name := r.cur.Name()
			_ = r.cur.Close()
			r.cur = nil
			if r.left != 0 {
				return n, fmt.Errorf("snapshot: %s is shorter than its index says", name)
			}
			if n == 0 {
				continue
			}
			return n, nil
		}
		return n, err
	}
}

// WriteTo writes the remaining frames to w, each read whole into one
// buffer: an export spends most of its time on files this way, not on
// system calls.
func (r *frameReader) WriteTo(w io.Writer) (int64, error) {
	var total int64
	if r.cur != nil {
		// Read already started a frame; finish it the slow way.
		for r.cur != nil {
			var buf [32 << 10]byte
			n, err := r.Read(buf[:])
			if _, werr := w.Write(buf[:n]); werr != nil {
				return total, werr
			}
			total += int64(n)
			if err != nil {
				return total, err
			}
		}
	}
	var buf []byte
	for ; r.next < len(r.f.Frames); r.next++ {
		raw, err := r.f.ReadFrame(r.next, buf)
		if err != nil {
			return total, err
		}
		buf = raw
		n, err := w.Write(raw)
		total += int64(n)
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// readExactly reads the file at path, which must hold length bytes, into
// buf, which has room for one byte more to tell a longer file.
func readExactly(path string, buf []byte, length int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	n, err := io.ReadFull(f, buf)
	switch {
	case err == io.ErrUnexpectedEOF || err == io.EOF:
		if int64(n) != length {
			return nil, fmt.Errorf("snapshot: %s holds %d bytes, its index says %d", path, n, length)
		}
		return buf[:n], nil
	case err != nil:
		return nil, err
	default:
		return nil, fmt.Errorf("snapshot: %s is longer than its index says", path)
	}
}

// Close releases the open frame file, for a reader not read to its end.
func (r *frameReader) Close() error {
	if r.cur != nil {
		return r.cur.Close()
	}
	return nil
}

// Find returns the frame that holds the record with this key if the file
// has it: the last frame starting at or before the key, or -1 when the key
// sorts before every record.
func (f *File) Find(did, rkey string) int {
	return sort.Search(len(f.Frames), func(i int) bool {
		fr := f.Frames[i]
		return cmp.Or(strings.Compare(fr.DID, did), strings.Compare(fr.Rkey, rkey)) > 0
	}) - 1
}

// Records counts the records from frame i to the end.
func (f *File) Records(i int) uint64 {
	var n uint64
	for _, fr := range f.Frames[min(i, len(f.Frames)):] {
		n += uint64(fr.Records)
	}
	return n
}

// NextLine splits the first line off lines, as returned by Lines, and
// returns it without its newline along with its DID and record key.
func NextLine(lines []byte) (line, did, rkey, rest []byte, err error) {
	n := bytes.IndexByte(lines, '\n')
	if n < 0 {
		return nil, nil, nil, nil, errors.New("snapshot: frame does not end with a newline")
	}
	line, rest = lines[:n], lines[n+1:]
	did, rkey, err = lineKey(line)
	return line, did, rkey, rest, err
}
