package bft

import (
	"context"
	"crypto"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/unicitynetwork/bft-go-base/types"

	"github.com/unicitynetwork/aggregator-go/internal/config"
	"github.com/unicitynetwork/aggregator-go/internal/logger"
	"github.com/unicitynetwork/aggregator-go/internal/proofmaterial/prooftest"
)

func shardConf(epoch, epochStart uint64) *types.PartitionDescriptionRecord {
	return &types.PartitionDescriptionRecord{Version: 1, NetworkID: prooftest.NetworkID, PartitionID: prooftest.Partition,
		PartitionTypeID: 7, TypeIDLen: 8, UnitIDLen: 256, Epoch: epoch, EpochStart: epochStart}
}

func newConfClient(t *testing.T, conf *config.BFTConfig) *BFTClientImpl {
	t.Helper()
	log, err := logger.New("error", "text", "stdout", false)
	require.NoError(t, err)
	c, err := NewBFTClient(context.Background(), conf, nil, nil, nil, log, nil)
	require.NoError(t, err)
	return c
}

// The shard's certificates must commit to the shard's own configuration: the client pins the hash of
// the configured shard configuration (it used to pass nil, accepting a certificate of any configuration).
func TestTheClientPinsTheHashOfItsShardConfiguration(t *testing.T) {
	conf := &config.BFTConfig{ShardConf: shardConf(0, 1)}
	c := newConfClient(t, conf)
	want, err := conf.ShardConf.Hash(crypto.SHA256)
	require.NoError(t, err)
	require.NotEmpty(t, c.authn.shardConfHash)
	require.Equal(t, want, c.authn.shardConfHash)
}

func TestACertificateOfAnotherShardConfigurationIsRefused(t *testing.T) {
	f := prooftest.New(t, 2, 7, prooftest.Hash("root"), 80)
	a := newUCAuthenticator(prooftest.NetworkID, stubTrustBases{f.TrustBase})
	verify := func() error {
		return a.verifyUC(context.Background(), f.UC, prooftest.Partition, f.Shard)
	}

	// the certificate's own configuration is accepted
	a.withShardConfHash(f.UC.ShardConfHash)
	require.NoError(t, verify())

	// any other configuration hash: refused before any authority is consulted
	other := append([]byte(nil), f.UC.ShardConfHash...)
	other[0] ^= 1
	a = newUCAuthenticator(prooftest.NetworkID, stubTrustBases{f.TrustBase}).withShardConfHash(other)
	err := verify()
	require.ErrorContains(t, err, "invalid shard configuration hash")
	require.Zero(t, a.authorityLoads.Load(), "refused before the trust base is read")
}
