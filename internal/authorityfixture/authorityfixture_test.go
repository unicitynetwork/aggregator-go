package authorityfixture

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-go-base/types"
)

const testdata = "../../testdata"

// The committed authorities are exactly what the generator makes of the corpora.
func TestCommittedAuthoritiesAreTheGeneratorOutput(t *testing.T) {
	want, err := Generate(testdata)
	require.NoError(t, err)
	entries, err := os.ReadDir(filepath.Join(testdata, Dir))
	require.NoError(t, err)
	require.Len(t, entries, len(want))
	for name, b := range want {
		got, err := os.ReadFile(filepath.Join(testdata, Dir, name))
		require.NoError(t, err)
		require.Equal(t, b, got, "%s differs: regenerate with cmd/gen-v2-authority-fixtures", name)
	}
}

// Every v2 authority has the members, quorum, network and epoch of its source, and opens only under its own pin.
func TestAuthoritiesMatchTheirSources(t *testing.T) {
	s, err := Load(testdata)
	require.NoError(t, err)
	require.NotEmpty(t, s.Manifest.Authorities)
	for _, a := range s.Manifest.Authorities {
		t.Run(a.File, func(t *testing.T) {
			for _, src := range a.Sources {
				raw, err := os.ReadFile(filepath.Join(testdata, src))
				require.NoError(t, err)
				v1 := &types.RootTrustBaseV1{}
				require.NoError(t, v1.UnmarshalCBOR(raw))
				v2, err := s.For(raw)
				require.NoError(t, err)
				require.Equal(t, v1.NetworkID, v2.NetworkID)
				require.Equal(t, v1.Epoch, v2.Epoch)
				require.Equal(t, v1.EpochStart, v2.EpochStart)
				require.Equal(t, v1.RootNodes, v2.RootNodes)
				require.Equal(t, v1.QuorumThreshold, v2.QuorumThreshold)
				// By content: version 1 may hold an empty value where version 2 has none.
				require.True(t, bytes.Equal(v1.StateHash, v2.StateHash), "state hash")
				require.True(t, bytes.Equal(v1.ChangeRecordHash, v2.ChangeRecordHash), "change record hash")
			}

			bundle, err := os.ReadFile(filepath.Join(testdata, Dir, a.File))
			require.NoError(t, err)
			pin, err := hex.DecodeString(a.EntryID)
			require.NoError(t, err)
			pin[0] ^= 1
			_, err = Open(bundle, pin)
			require.Error(t, err, "opened under another pin")
		})
	}
}
