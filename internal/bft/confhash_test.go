package bft

import (
	"bytes"
	"context"
	"crypto"
	"log/slog"
	"strings"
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

func confHash(t *testing.T, conf *types.PartitionDescriptionRecord) []byte {
	t.Helper()
	h, err := conf.Hash(crypto.SHA256)
	require.NoError(t, err)
	return h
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
// the configured shard configuration (it used to pass nil, accepting a certificate of any
// configuration), and of the next one when it is configured.
func TestTheClientPinsTheHashOfItsShardConfiguration(t *testing.T) {
	current, next := shardConf(0, 1), shardConf(1, 100)

	c := newConfClient(t, &config.BFTConfig{ShardConf: current})
	require.Equal(t, [][]byte{confHash(t, current)}, c.authn.shardConfHashes)

	c = newConfClient(t, &config.BFTConfig{ShardConf: current, NextShardConf: next})
	require.Equal(t, [][]byte{confHash(t, current), confHash(t, next)}, c.authn.shardConfHashes)
	require.NotEqual(t, c.authn.shardConfHashes[0], c.authn.shardConfHashes[1])
}

func TestACertificateOfAnotherShardConfigurationIsRefused(t *testing.T) {
	f := prooftest.New(t, 2, 7, prooftest.Hash("root"), 80)
	a := newUCAuthenticator(prooftest.NetworkID, stubTrustBases{f.TrustBase})
	verify := func() error {
		return a.verifyUC(context.Background(), f.UC, prooftest.Partition, f.Shard)
	}

	// the certificate's own configuration is accepted
	a.withShardConfHashes(f.UC.ShardConfHash)
	require.NoError(t, verify())

	// any other configuration hash: refused before any authority is consulted
	other := append([]byte(nil), f.UC.ShardConfHash...)
	other[0] ^= 1
	a = newUCAuthenticator(prooftest.NetworkID, stubTrustBases{f.TrustBase}).withShardConfHashes(other)
	err := verify()
	require.ErrorContains(t, err, "invalid shard configuration hash")
	require.Zero(t, a.authorityLoads.Load(), "refused before the trust base is read")
}

// A shard configuration change: a node configured with the current and the next configuration
// accepts the validly signed certificates from both sides of the switch, and refuses those of a third
// configuration. After the next configuration is made the current one, the old one is refused.
func TestBothSidesOfAShardConfigurationSwitchAreAccepted(t *testing.T) {
	current, next := shardConf(0, 1), shardConf(1, 100)
	before := prooftest.NewWithShardConfHash(t, 2, 7, prooftest.Hash("before"), 80, confHash(t, current))
	after := prooftest.NewWithShardConfHash(t, 2, 8, prooftest.Hash("after"), 120, confHash(t, next))
	third := prooftest.NewWithShardConfHash(t, 2, 9, prooftest.Hash("third"), 130, confHash(t, shardConf(2, 200)))

	// the authenticator of a node of the given configuration, with the fixtures' authority
	node := func(conf *config.BFTConfig) *ucAuthenticator {
		pinned := newConfClient(t, conf).authn.shardConfHashes
		return newUCAuthenticator(prooftest.NetworkID, stubTrustBases{before.TrustBase}).withShardConfHashes(pinned...)
	}
	verify := func(a *ucAuthenticator, f *prooftest.Fixture) error {
		return a.verifyUC(context.Background(), f.UC, prooftest.Partition, f.Shard)
	}

	both := node(&config.BFTConfig{ShardConf: current, NextShardConf: next})
	require.NoError(t, verify(both, before), "before the switch")
	require.NoError(t, verify(both, after), "after the switch")
	loads := both.authorityLoads.Load()
	require.ErrorContains(t, verify(both, third), "invalid shard configuration hash")
	require.Equal(t, loads, both.authorityLoads.Load(), "a third configuration is refused before the trust base is read")

	onlyCurrent := node(&config.BFTConfig{ShardConf: current})
	require.NoError(t, verify(onlyCurrent, before))
	require.ErrorContains(t, verify(onlyCurrent, after), "invalid shard configuration hash", "a node without the next configuration stops at the switch")

	promoted := node(&config.BFTConfig{ShardConf: next})
	require.NoError(t, verify(promoted, after))
	require.ErrorContains(t, verify(promoted, before), "invalid shard configuration hash")
}

// The operator moves the next file to BFT_SHARD_CONF_FILE once the root certifies under it. Right after
// the epoch start the root may still answer with a certificate of the current configuration, so the
// first authenticated certificate of the next one is logged, once.
func TestTheFirstCertificateOfTheNextShardConfigurationIsLogged(t *testing.T) {
	current, next := shardConf(0, 1), shardConf(1, 100)
	newClient := func(conf *config.BFTConfig) (*BFTClientImpl, *bytes.Buffer) {
		out := &bytes.Buffer{}
		log := &logger.Logger{Logger: slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo}))}
		c, err := NewBFTClient(context.Background(), conf, nil, nil, nil, log, nil)
		require.NoError(t, err)
		out.Reset()
		return c, out
	}
	uc := func(conf *types.PartitionDescriptionRecord) *types.UnicityCertificate {
		return &types.UnicityCertificate{ShardConfHash: confHash(t, conf)}
	}
	const line = "First certificate of the next shard configuration authenticated"

	c, out := newClient(&config.BFTConfig{ShardConf: current, NextShardConf: next})
	c.noteAuthenticated(t.Context(), uc(current))
	require.NotContains(t, out.String(), line, "a certificate of the current configuration")
	c.noteAuthenticated(t.Context(), uc(next))
	c.noteAuthenticated(t.Context(), uc(next))
	require.Equal(t, 1, strings.Count(out.String(), line), "logged once, on the first certificate of the next configuration")

	c, out = newClient(&config.BFTConfig{ShardConf: current})
	c.noteAuthenticated(t.Context(), uc(next))
	require.NotContains(t, out.String(), line, "no next configuration configured")
}
