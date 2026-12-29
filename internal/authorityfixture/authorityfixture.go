// Package authorityfixture holds the Unicity Trust Base v2 form of the authorities of the proof corpora
// (testdata/non-inclusion, testdata/uc-consolidation), which name theirs as version 1 trust bases.
//
// A seal signature does not depend on the version of the trust base that authenticates it, so the vectors
// of both corpora hold unchanged under the v2 authorities. The v2 authorities therefore live in a directory
// of their own (testdata/authorities/v2), and the corpora stay as they are for their existing consumers.
package authorityfixture

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/unicitynetwork/bft-go-base/types"
)

const (
	// Dir is the directory of the v2 authorities, relative to testdata.
	Dir = "authorities/v2"
	// ManifestFile lists the authorities.
	ManifestFile = "manifest.json"

	nonInclusionDir  = "non-inclusion/v2/authority"
	consolidationDir = "uc-consolidation/v1"
)

// Authority is one authority in its v2 form.
type Authority struct {
	// File is a complete trust base v2 bundle (CBOR tag 39015) that holds the genesis entry of the authority.
	File string `json:"file"`
	// EntryID (hex) is the ID of that entry, the pin a verifier opens the bundle with.
	EntryID string `json:"entryId"`
	SHA256  string `json:"sha256"`
	// SourceSHA256 is the checksum of the version 1 trust base (CBOR) of the same network, epoch, epoch start,
	// members and quorum. Sources are the corpus files with that content, relative to testdata.
	SourceSHA256 string   `json:"sourceSha256"`
	Sources      []string `json:"sources"`
}

// Manifest is the content of ManifestFile.
type Manifest struct {
	Description string      `json:"description"`
	Generator   string      `json:"generator"`
	Authorities []Authority `json:"authorities"`
}

// Generate converts every authority of the corpora below testdata and returns the files of Dir by name.
func Generate(testdata string) (map[string][]byte, error) {
	sources, err := sourceFiles(testdata)
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{}
	m := Manifest{
		Description: "The authorities of the non-inclusion and uc-consolidation corpora as trust base v2 bundles. " +
			"Every vector has the same expected result when the version 1 trust base it names is replaced by the bundle with that source.",
		Generator: "go run ./cmd/gen-v2-authority-fixtures",
	}
	index := map[string]int{} // source checksum -> position in m.Authorities
	for _, src := range sources {
		v1, err := os.ReadFile(filepath.Join(testdata, filepath.FromSlash(src)))
		if err != nil {
			return nil, err
		}
		sum := digest(v1)
		if i, ok := index[sum]; ok {
			m.Authorities[i].Sources = append(m.Authorities[i].Sources, src)
			continue
		}
		bundle, id, err := Convert(v1)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", src, err)
		}
		name := fileName(src)
		if _, ok := files[name]; ok {
			return nil, fmt.Errorf("%s: another authority is already named %s", src, name)
		}
		files[name] = bundle
		index[sum] = len(m.Authorities)
		m.Authorities = append(m.Authorities, Authority{File: name, EntryID: hex.EncodeToString(id[:]),
			SHA256: digest(bundle), SourceSHA256: sum, Sources: []string{src}})
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	files[ManifestFile] = append(b, '\n')
	return files, nil
}

// sourceFiles are the version 1 trust bases of both corpora in a fixed order, relative to testdata.
func sourceFiles(testdata string) ([]string, error) {
	var out []string
	for _, dir := range []string{nonInclusionDir, consolidationDir} {
		root := filepath.Join(testdata, filepath.FromSlash(dir))
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			rel, err := filepath.Rel(testdata, p)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			if path.Ext(rel) == ".cbor" && (dir == nonInclusionDir || path.Base(rel) == "trust-base.cbor") {
				out = append(out, rel)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// fileName names an authority after its first source: the file in the non-inclusion corpus, the case in the
// consolidation corpus.
func fileName(src string) string {
	if strings.HasPrefix(src, nonInclusionDir+"/") {
		return "non-inclusion-" + path.Base(src)
	}
	return "uc-consolidation-" + path.Base(path.Dir(src)) + ".cbor"
}

// Convert returns the bundle with the genesis entry of the same authority as the version 1 trust base, and the
// ID of that entry.
func Convert(v1 []byte) ([]byte, [types.TrustBaseV2IDLen]byte, error) {
	var id [types.TrustBaseV2IDLen]byte
	tb := &types.RootTrustBaseV1{}
	if err := tb.UnmarshalCBOR(v1); err != nil {
		return nil, id, fmt.Errorf("decoding the version 1 trust base: %w", err)
	}
	e := types.NewRootTrustBaseV2()
	e.NetworkID, e.Epoch, e.EpochStart = tb.NetworkID, tb.Epoch, tb.EpochStart
	e.RootNodes, e.QuorumThreshold = tb.RootNodes, tb.QuorumThreshold
	e.StateHash, e.ChangeRecordHash = tb.StateHash, tb.ChangeRecordHash
	e.PreviousEntryID = make([]byte, types.TrustBaseV2IDLen)
	if err := e.Validate(); err != nil {
		return nil, id, fmt.Errorf("the authority is not a valid trust base v2 genesis entry: %w", err)
	}
	raw, err := e.MarshalCBOR()
	if err != nil {
		return nil, id, err
	}
	if id, err = e.EntryID(); err != nil {
		return nil, id, err
	}
	bundle, err := types.EncodeTrustBaseBundle([][]byte{raw})
	return bundle, id, err
}

// Set is the committed v2 authorities.
type Set struct {
	Manifest Manifest
	dir      string
}

// Load reads the manifest of the v2 authorities below testdata.
func Load(testdata string) (*Set, error) {
	s := &Set{dir: filepath.Join(testdata, filepath.FromSlash(Dir))}
	b, err := os.ReadFile(filepath.Join(s.dir, ManifestFile))
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &s.Manifest); err != nil {
		return nil, fmt.Errorf("%s: %w", ManifestFile, err)
	}
	return s, nil
}

// For opens the v2 form of the authority with the given version 1 trust base bytes.
func (s *Set) For(v1 []byte) (*types.RootTrustBaseV2, error) {
	sum := digest(v1)
	for _, a := range s.Manifest.Authorities {
		if a.SourceSHA256 != sum {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.dir, a.File))
		if err != nil {
			return nil, err
		}
		pin, err := hex.DecodeString(a.EntryID)
		if err != nil {
			return nil, err
		}
		return Open(b, pin)
	}
	return nil, fmt.Errorf("no v2 authority for the version 1 trust base with SHA-256 %s", sum)
}

// Open decodes a bundle and verifies it from the pinned genesis entry, as a verifier with a configured trust
// base does. It returns that entry, the only one of these bundles.
func Open(bundle, pin []byte) (*types.RootTrustBaseV2, error) {
	if len(pin) != types.TrustBaseV2IDLen {
		return nil, errors.New("the pinned entry ID has a wrong length")
	}
	b, err := types.DecodeTrustBaseBundle(bundle, types.TrustBaseLimits{MaxBytes: len(bundle), MaxEntries: 1})
	if err != nil {
		return nil, err
	}
	if len(b.Entries) != 1 {
		return nil, fmt.Errorf("the bundle holds %d entries, not one", len(b.Entries))
	}
	if err := types.VerifyTrustBaseBundle(b, [types.TrustBaseV2IDLen]byte(bytes.Clone(pin))); err != nil {
		return nil, err
	}
	return b.Entries[0], nil
}

func digest(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
