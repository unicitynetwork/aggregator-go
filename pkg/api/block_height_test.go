package api

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBlockHeightJSON_WithCommitments(t *testing.T) {
	out, err := json.Marshal(&GetBlockHeightResponse{
		BlockNumber: NewBigIntFromUint64(12),
		Commitments: &CommitmentCount{
			Count:               NewBigIntFromUint64(5),
			CountedThroughBlock: NewBigIntFromUint64(11),
		},
	})
	require.NoError(t, err)
	require.Equal(t, `{"blockNumber":"12","commitments":{"count":"5","countedThroughBlock":"11"}}`, string(out))
}

func TestBlockHeightJSON_WithoutCommitments(t *testing.T) {
	out, err := json.Marshal(&GetBlockHeightResponse{BlockNumber: NewBigIntFromUint64(12)})
	require.NoError(t, err)
	require.Equal(t, `{"blockNumber":"12"}`, string(out))
}
