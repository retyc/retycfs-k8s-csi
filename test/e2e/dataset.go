//go:build e2e

package e2e

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"time"
)

// A Dataset is a tree of files whose names, sizes and contents all follow from a seed: the same
// seed gives the same bytes on every run and every machine, so a test can write it through one
// node and check it, file by file, through another, without keeping a copy anywhere.
type Dataset struct {
	Seed  string
	Root  string // directory of the volume the files go under, relative to its root
	Files []DatasetFile
}

// A DatasetFile is one file of a Dataset; its content is DatasetFile.Content.
type DatasetFile struct {
	Path string // relative to the dataset's Root, slash-separated
	Size int64
	seed uint64
}

// DatasetSpec shapes a Dataset: Files files spread over Dirs directories. Sizes follow a fixed
// mix: mostly small files, some of a few hundred KiB, a few of several MiB (the CLI's chunking).
type DatasetSpec struct {
	Seed  string
	Root  string
	Dirs  int
	Files int
}

// SmallDataset is the dataset each scenario writes for itself: about 300 files, ~70 MiB.
func SmallDataset(seed string) DatasetSpec {
	return DatasetSpec{Seed: seed, Root: "dataset", Dirs: 12, Files: 300}
}

// NewDataset builds the file list of spec. It is deterministic in spec alone.
func NewDataset(spec DatasetSpec) *Dataset {
	base := seedOf(spec.Seed, "")
	rng := rand.New(rand.NewPCG(base, base^0x9e3779b97f4a7c15)) //nolint:gosec // test data, not a secret
	d := &Dataset{Seed: spec.Seed, Root: spec.Root}
	for i := range spec.Files {
		p := fmt.Sprintf("d%03d/f%05d.bin", i%spec.Dirs, i)
		d.Files = append(d.Files, DatasetFile{Path: p, Size: pickSize(rng), seed: seedOf(spec.Seed, p)})
	}
	sort.Slice(d.Files, func(a, b int) bool { return d.Files[a].Path < d.Files[b].Path })

	return d
}

// pickSize draws a size: 70 % under 16 KiB (empty files included), 25 % up to 512 KiB, 5 % between
// 1 and 6 MiB.
func pickSize(rng *rand.Rand) int64 {
	switch r := rng.IntN(100); {
	case r < 70:
		return rng.Int64N(16 << 10)
	case r < 95:
		return 16<<10 + rng.Int64N(496<<10)
	default:
		return 1<<20 + rng.Int64N(5<<20)
	}
}

func seedOf(seed, path string) uint64 {
	sum := sha256.Sum256([]byte(seed + "\x00" + path))

	return binary.LittleEndian.Uint64(sum[:8])
}

// Content is the file's bytes: a ChaCha8 stream keyed by the dataset's seed and the file's path.
func (f DatasetFile) Content() io.Reader {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], f.seed)

	return io.LimitReader(rand.NewChaCha8(key), f.Size)
}

// SHA256 is the hex digest of the file's content.
func (f DatasetFile) SHA256() string {
	h := sha256.New()
	_, _ = io.Copy(h, f.Content())

	return hex.EncodeToString(h.Sum(nil))
}

// TotalSize is the sum of the files' sizes.
func (d *Dataset) TotalSize() int64 {
	var n int64
	for _, f := range d.Files {
		n += f.Size
	}

	return n
}

// Manifest maps each file's path, relative to the volume (Root included), to its SHA-256.
func (d *Dataset) Manifest() map[string]string {
	m := make(map[string]string, len(d.Files))
	for _, f := range d.Files {
		m[d.Root+"/"+f.Path] = f.SHA256()
	}

	return m
}

// WriteTar writes the dataset as a tar stream, its paths under Root. busybox tar in the pod
// unpacks it on the volume.
func (d *Dataset) WriteTar(w io.Writer) error {
	tw := tar.NewWriter(w)
	dirs := map[string]bool{}
	mtime := time.Unix(1_700_000_000, 0)
	for _, f := range d.Files {
		dir := d.Root + "/" + f.Path[:strings.LastIndex(f.Path, "/")]
		for _, p := range []string{d.Root, dir} {
			if dirs[p] {
				continue
			}
			dirs[p] = true
			hdr := &tar.Header{Typeflag: tar.TypeDir, Name: p + "/", Mode: 0o755, ModTime: mtime}
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
		}
		hdr := &tar.Header{Typeflag: tar.TypeReg, Name: d.Root + "/" + f.Path, Mode: 0o644, Size: f.Size, ModTime: mtime}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := io.Copy(tw, f.Content()); err != nil {
			return err
		}
	}

	return tw.Close()
}

// ParseSHA256Sums reads the output of `sha256sum` run from the volume's root (lines
// "<digest>  ./<path>") into path → digest.
func ParseSHA256Sums(out string) (map[string]string, error) {
	m := map[string]string{}
	for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		if line == "" {
			continue
		}
		sum, path, ok := strings.Cut(line, "  ")
		if !ok || len(sum) != 64 {
			return nil, fmt.Errorf("unexpected sha256sum line %q", line)
		}
		m[strings.TrimPrefix(path, "./")] = sum
	}

	return m, nil
}

// DiffManifest compares the digests read on a volume with the expected ones and describes every
// missing, extra or corrupted file (at most limit of them, then a count).
func DiffManifest(want, got map[string]string, limit int) []string {
	var diffs []string
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		switch g, ok := got[k]; {
		case !ok:
			diffs = append(diffs, "missing "+k)
		case g != want[k]:
			diffs = append(diffs, "corrupted "+k)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			diffs = append(diffs, "unexpected "+k)
		}
	}
	if len(diffs) > limit {
		diffs = append(diffs[:limit], "... and "+strconv.Itoa(len(diffs)-limit)+" more")
	}

	return diffs
}

// SeqContent is what `seq 1 n` prints: the writer pods produce their files with it, so the test
// knows each file's content from its number alone.
func SeqContent(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		b.WriteString(strconv.Itoa(i))
		b.WriteByte('\n')
	}

	return b.String()
}

// SeqSHA256 is the digest of SeqContent(n).
func SeqSHA256(n int) string {
	sum := sha256.Sum256([]byte(SeqContent(n)))

	return hex.EncodeToString(sum[:])
}
