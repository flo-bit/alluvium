// Package snapshot is the on-disk format alluvium exports are served from:
// an immutable directory holding every current record at one point of the
// source's event stream.
//
//	<root>/current -> 51655620   symlink to the served snapshot
//	<root>/51655620/             named by its cursor
//	  manifest.json              cursor, time and the collections
//	  data/<base>.idx            a collection's frame index
//	  data/<base>-<n>.zst        its export lines, one zstd frame per file (format 2)
//	  data/<base>.zst            or all its frames in one file (format 1)
//	  hidden/                    records of hidden accounts, same format, not served
//	  accounts.zst               hidden accounts, and each account's collections
//
// A snapshot is a pure function of the events it covers: building it in one
// step or in several yields the same bytes.
package snapshot

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Version is the format a build writes by default. Format 2 stores every
// frame of a collection in a file of its own, so that a build hard-links
// the frames it keeps; format 1 stores a collection's frames in one file.
// Both are read, and a build converts from one to the other. Any other
// version is rebuilt from scratch.
const Version = 2

// Readable reports whether this build reads snapshots of format version.
func Readable(version int) bool { return version == 1 || version == 2 }

var (
	// ErrNone reports that no snapshot has been published yet.
	ErrNone = errors.New("snapshot: none published")
	// ErrVersion reports a snapshot written in another format.
	ErrVersion = errors.New("snapshot: format version mismatch")
)

type Manifest struct {
	Version int `json:"version"`
	// Cursor is the sequence number, on the source Jetstream, of the last
	// event the snapshot includes. Replaying the source from Cursor on top
	// of the snapshot converges.
	Cursor uint64 `json:"cursor"`
	// TimeUS is when the source witnessed that event. Replaying any
	// Jetstream instance from a little before it also converges.
	TimeUS  int64     `json:"time_us"`
	BuiltAt time.Time `json:"built_at"`
	// Excludes lists the collections the snapshot does not carry (exact
	// names or "prefix.*"), because the source does not archive them or
	// the build leaves them out, so an absent collection is not mistaken
	// for an empty one.
	Excludes []string `json:"excludes"`
	// Collections is sorted by NSID.
	Collections []Collection `json:"collections"`
}

type Collection struct {
	NSID string `json:"nsid"`
	// File names the collection's files under data/ and hidden/: <base>.zst,
	// whose index is <base>.idx and, split, whose frames are <base>-<n>.zst.
	File string `json:"file"`
	// Records and Bytes describe data/, which has no files of the
	// collection when it has no served records. Bytes is the size of its
	// frames.
	Records uint64 `json:"records"`
	Bytes   int64  `json:"bytes"`
	// Hidden counts the records in hidden/<File>.
	Hidden uint64 `json:"hidden,omitempty"`
}

var excludeRe = regexp.MustCompile(`^[a-zA-Z0-9-]+((\.[a-zA-Z0-9-]+)+|(\.[a-zA-Z0-9-]+)*\.\*)$`)

// ValidExclude reports whether p is an exclude pattern: a name of two or
// more dot-separated segments, or a prefix of one or more followed by ".*".
func ValidExclude(p string) bool { return excludeRe.MatchString(p) }

// excludePrefix returns the prefix, ending in ".", of a "prefix.*" pattern.
func excludePrefix(p string) (string, bool) {
	prefix, ok := strings.CutSuffix(p, "*")
	return prefix, ok && strings.HasSuffix(prefix, ".")
}

// Covers reports whether patterns exclude everything p does.
func Covers(patterns []string, p string) bool {
	prefix, ok := excludePrefix(p)
	if !ok {
		return Excluded(patterns, p)
	}
	for _, q := range patterns {
		if qPrefix, ok := excludePrefix(q); ok && strings.HasPrefix(prefix, qPrefix) {
			return true
		}
	}
	return false
}

// Excluded reports whether nsid matches one of patterns: exact NSIDs or
// "prefix.*", which matches every NSID that starts with "prefix.".
func Excluded(patterns []string, nsid string) bool {
	for _, p := range patterns {
		if prefix, ok := excludePrefix(p); ok {
			if strings.HasPrefix(nsid, prefix) {
				return true
			}
		} else if p == nsid {
			return true
		}
	}
	return false
}

// FileName is the file a collection is stored in. NSIDs differ by case and
// can be longer than a file name, so the name is a hash.
func FileName(nsid string) string {
	sum := sha256.Sum256([]byte(nsid))
	return hex.EncodeToString(sum[:12]) + ".zst"
}

// Snapshot is an opened snapshot directory.
type Snapshot struct {
	Dir string
	// ID is the directory's name: the cursor.
	ID       string
	Manifest Manifest
}

// Open reads the snapshot in dir.
func Open(dir string) (*Snapshot, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, err
	}
	s := &Snapshot{Dir: dir, ID: filepath.Base(dir)}
	if err := json.Unmarshal(raw, &s.Manifest); err != nil {
		return nil, fmt.Errorf("snapshot: %s: %w", dir, err)
	}
	if !Readable(s.Manifest.Version) {
		return nil, fmt.Errorf("%w: %s has %d, this build reads 1 and 2", ErrVersion, dir, s.Manifest.Version)
	}
	return s, nil
}

// CurrentID returns the name of the snapshot root/current points to.
func CurrentID(root string) (string, error) {
	id, err := os.Readlink(filepath.Join(root, "current"))
	if errors.Is(err, fs.ErrNotExist) {
		return "", ErrNone
	}
	return id, err
}

// Current opens the snapshot root/current points to.
func Current(root string) (*Snapshot, error) {
	id, err := CurrentID(root)
	if err != nil {
		return nil, err
	}
	return Open(filepath.Join(root, id))
}

// Collection finds a collection in the manifest.
func (s *Snapshot) Collection(nsid string) (Collection, bool) {
	cs := s.Manifest.Collections
	i := sort.Search(len(cs), func(i int) bool { return cs[i].NSID >= nsid })
	if i < len(cs) && cs[i].NSID == nsid {
		return cs[i], true
	}
	return Collection{}, false
}

// Split reports whether the snapshot stores a file per frame (format 2).
func (s *Snapshot) Split() bool { return s.Manifest.Version >= 2 }

func (s *Snapshot) DataPath(c Collection) string   { return filepath.Join(s.Dir, "data", c.File) }
func (s *Snapshot) HiddenPath(c Collection) string { return filepath.Join(s.Dir, "hidden", c.File) }
func (s *Snapshot) AccountsPath() string           { return filepath.Join(s.Dir, "accounts.zst") }

// WriteManifest writes dir's manifest.
func WriteManifest(dir string, m Manifest) error {
	if m.Excludes == nil {
		m.Excludes = []string{}
	}
	if m.Collections == nil {
		m.Collections = []Collection{}
	}
	raw, err := json.MarshalIndent(m, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "manifest.json"), append(raw, '\n'), 0o644)
}

// Publish moves the finished snapshot in dir into root under its cursor
// and points root/current at it. The snapshot served until now stays, for
// requests that are about to open its files, until Prune.
func Publish(root, dir string, cursor uint64) error {
	id := strconv.FormatUint(cursor, 10)
	// A snapshot is tens of thousands of files, most of them tiny, so
	// they are flushed to disk together instead of one by one, before
	// anything points at them.
	syscall.Sync()
	if err := os.Rename(dir, filepath.Join(root, id)); err != nil {
		return err
	}
	link := filepath.Join(root, "current.tmp")
	_ = os.Remove(link)
	if err := os.Symlink(id, link); err != nil {
		return err
	}
	if err := os.Rename(link, filepath.Join(root, "current")); err != nil {
		return err
	}
	syscall.Sync()
	return nil
}

// Hold keeps the snapshot from being pruned until release is called: a
// split snapshot's frames are opened as they are read, so an export must
// hold its snapshot while it streams. Holding takes a shared lock on the
// snapshot's directory; it fails while Prune is removing it.
func (s *Snapshot) Hold() (release func(), err error) {
	f, err := os.Open(s.Dir)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("snapshot: %s is being removed: %w", s.ID, err)
	}
	// Prune may have removed it between Open and the lock.
	if _, err := os.Stat(filepath.Join(s.Dir, "manifest.json")); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() { _ = f.Close() }, nil
}

// Prune removes every snapshot in root except the current one and those
// held by exports, which a later Prune removes. It returns the names of
// the snapshots it kept for that reason.
func Prune(root string) (held []string, err error) {
	current, err := CurrentID(root)
	if err != nil && !errors.Is(err, ErrNone) {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if _, err := strconv.ParseUint(e.Name(), 10, 64); err != nil || !e.IsDir() || e.Name() == current {
			continue
		}
		removed, err := remove(filepath.Join(root, e.Name()))
		if err != nil {
			return held, err
		}
		if !removed {
			held = append(held, e.Name())
		}
	}
	return held, nil
}

// remove removes a snapshot directory unless an export holds it.
func remove(dir string) (bool, error) {
	f, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		return false, err
	}
	return true, os.RemoveAll(dir)
}
