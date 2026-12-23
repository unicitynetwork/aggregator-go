package config

import (
	"encoding/json"
	"github.com/unicitynetwork/aggregator-go/pkg/api"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	bfttypes "github.com/unicitynetwork/bft-go-base/types"
)

func validTestConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Port:                      "3000",
			HTTP2MaxConcurrentStreams: 1,
		},
		Database: DatabaseConfig{
			URI:                            "mongodb://localhost:27017",
			Database:                       "aggregator",
			FinalizationInsertChunkWorkers: 1,
		},
		Logging: LoggingConfig{
			Level: "info",
		},
		HA: HAConfig{
			BlockSyncInterval: time.Second,
		},
		Sharding: ShardingConfig{
			Mode:          ShardingModeStandalone,
			ShardIDLength: 4,
		},
		Processing: ProcessingConfig{
			CommitmentStreamBufferSize: 10000,
			CollectPhaseDuration:       200 * time.Millisecond,
			CollectMiniBatchSize:       500,
		},
		BFT: BFTConfig{
			Enabled:   false,
			AllowStub: true,
		},
	}
}

func validBFTShardTestConfig(t *testing.T) *Config {
	t.Helper()

	cfg := validTestConfig()
	cfg.Sharding.Mode = ShardingModeBFTShard
	cfg.BFT.Enabled = true
	cfg.BFT.BootstrapAddresses = []string{"/ip4/127.0.0.1/tcp/26662/p2p/16Uiu2HAm6eQMr2sQVbcWZsPPbpc2Su7AnnMVGHpC23PUzGTAATnp"}
	cfg.BFT.ShardConf = &bfttypes.PartitionDescriptionRecord{
		PartitionID: api.AggregationPartitionID,
		ShardID:     shardIDFromHex(t, "0x40"),
	}
	return cfg
}

func shardIDFromHex(t *testing.T, h string) bfttypes.ShardID {
	t.Helper()
	var id bfttypes.ShardID
	if err := id.UnmarshalText([]byte(h)); err != nil {
		t.Fatalf("invalid test shard ID %q: %v", h, err)
	}
	return id
}

func TestConfigValidate_FinalizationInsertChunking(t *testing.T) {
	t.Run("disabled chunking is valid", func(t *testing.T) {
		cfg := validTestConfig()

		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() returned error: %v", err)
		}
	})

	t.Run("negative chunk size is invalid", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.Database.FinalizationInsertChunkSize = -1

		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate() expected error, got nil")
		}
		if !strings.Contains(err.Error(), "MONGODB_FINALIZATION_INSERT_CHUNK_SIZE") {
			t.Fatalf("Validate() error = %q, want chunk size env name", err.Error())
		}
	})

	t.Run("enabled chunking requires positive workers", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.Database.FinalizationInsertChunkSize = 500
		cfg.Database.FinalizationInsertChunkWorkers = 0

		err := cfg.Validate()
		if err == nil {
			t.Fatal("Validate() expected error, got nil")
		}
		if !strings.Contains(err.Error(), "MONGODB_FINALIZATION_INSERT_CHUNK_WORKERS") {
			t.Fatalf("Validate() error = %q, want worker env name", err.Error())
		}
	})
}

func TestConfigValidateMongoWriteConcern(t *testing.T) {
	t.Run("default is valid", func(t *testing.T) {
		cfg := validTestConfig()

		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() returned error: %v", err)
		}
	})

	t.Run("majority journal is valid", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.Database.WriteConcern = "majority"
		cfg.Database.WriteJournal = true

		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() returned error: %v", err)
		}
	})

	t.Run("invalid write concern", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.Database.WriteConcern = "2"

		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "MONGODB_WRITE_CONCERN") {
			t.Fatalf("Validate() error = %v, want MONGODB_WRITE_CONCERN error", err)
		}
	})
}

func TestConfigValidate_CommitmentStreamBufferSize(t *testing.T) {
	cfg := validTestConfig()
	cfg.Processing.CommitmentStreamBufferSize = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !strings.Contains(err.Error(), "COMMITMENT_STREAM_BUFFER_SIZE") {
		t.Fatalf("Validate() error = %q, want stream buffer env name", err.Error())
	}
}

func TestConfigValidate_CollectPhaseDuration(t *testing.T) {
	cfg := validTestConfig()
	cfg.Processing.CollectPhaseDuration = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !strings.Contains(err.Error(), "COLLECT_PHASE_DURATION") {
		t.Fatalf("Validate() error = %q, want collect phase env name", err.Error())
	}
}

func TestConfigValidate_CollectMiniBatchSize(t *testing.T) {
	cfg := validTestConfig()
	cfg.Processing.CollectMiniBatchSize = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !strings.Contains(err.Error(), "COLLECT_MINI_BATCH_SIZE") {
		t.Fatalf("Validate() error = %q, want mini batch env name", err.Error())
	}
}

func TestConfigValidate_BlockSyncInterval(t *testing.T) {
	cfg := validTestConfig()
	cfg.HA.Enabled = true
	cfg.HA.ServerID = "server-1"
	cfg.HA.BlockSyncInterval = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !strings.Contains(err.Error(), "BLOCK_SYNC_INTERVAL") {
		t.Fatalf("Validate() error = %q, want block sync interval env name", err.Error())
	}
}

func TestConfigValidateTraceLogLevel(t *testing.T) {
	cfg := validTestConfig()
	cfg.Logging.Level = "trace"

	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() returned error: %v", err)
	}
}

func TestConfigValidateSMTBackend(t *testing.T) {
	t.Run("memory is default", func(t *testing.T) {
		cfg := validTestConfig()

		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() returned error: %v", err)
		}
	})

	t.Run("invalid backend", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.SMT.Backend = "bad"

		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "SMT_BACKEND") {
			t.Fatalf("Validate() error = %v, want SMT_BACKEND error", err)
		}
	})

	t.Run("rocksdb requires path", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.SMT.Backend = SMTBackendRocksDB

		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "SMT_DISK_PATH") {
			t.Fatalf("Validate() error = %v, want SMT_DISK_PATH error", err)
		}
	})

	t.Run("rocksdb rejects HA outside bft shard mode", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.HA.Enabled = true
		cfg.HA.ServerID = "server-1"
		cfg.SMT.Backend = SMTBackendRocksDB
		cfg.SMT.DiskPath = t.TempDir()

		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "SHARDING_MODE=bft-shard") {
			t.Fatalf("Validate() error = %v, want bft-shard HA rejection", err)
		}
	})

	t.Run("rocksdb rejects child mode", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.SMT.Backend = SMTBackendRocksDB
		cfg.SMT.DiskPath = t.TempDir()
		cfg.Sharding.Mode = ShardingModeChild
		cfg.Sharding.Child.ParentRpcAddr = "http://localhost:3009"
		cfg.Sharding.Child.ShardID = 2
		cfg.Sharding.Child.ParentPollTimeout = time.Second
		cfg.Sharding.Child.ParentPollInterval = time.Second

		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "SHARDING_MODE=child") {
			t.Fatalf("Validate() error = %v, want child-mode rejection", err)
		}
	})

	t.Run("rocksdb rejects parent mode", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.SMT.Backend = SMTBackendRocksDB
		cfg.SMT.DiskPath = t.TempDir()
		cfg.Sharding.Mode = ShardingModeParent

		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "SHARDING_MODE=parent") {
			t.Fatalf("Validate() error = %v, want parent-mode rejection", err)
		}
	})

	t.Run("rocksdb accepts standalone without HA", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.SMT.Backend = SMTBackendRocksDB
		cfg.SMT.DiskPath = t.TempDir()
		cfg.Sharding.Mode = ShardingModeStandalone

		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() returned error: %v", err)
		}
	})

	t.Run("rocksdb accepts HA bft shard", func(t *testing.T) {
		cfg := validBFTShardTestConfig(t)
		cfg.HA.Enabled = true
		cfg.HA.ServerID = "server-1"
		cfg.SMT.Backend = SMTBackendRocksDB
		cfg.SMT.DiskPath = t.TempDir()

		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() returned error: %v", err)
		}
	})
}

func TestMongoWriteConcernEnvDefaults(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")
	t.Setenv("MONGODB_WRITE_CONCERN", "")
	t.Setenv("MONGODB_WRITE_JOURNAL", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Database.WriteConcern != "majority" {
		t.Fatalf("Database.WriteConcern = %q, want majority", cfg.Database.WriteConcern)
	}
	if !cfg.Database.WriteJournal {
		t.Fatal("Database.WriteJournal = false, want true")
	}
}

func TestCollectMiniBatchSizeEnv(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Processing.CollectMiniBatchSize != 500 {
		t.Fatalf("CollectMiniBatchSize = %d, want default 500", cfg.Processing.CollectMiniBatchSize)
	}

	t.Setenv("COLLECT_MINI_BATCH_SIZE", "750")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Processing.CollectMiniBatchSize != 750 {
		t.Fatalf("CollectMiniBatchSize = %d, want env override 750", cfg.Processing.CollectMiniBatchSize)
	}
}

func TestCommitmentCountEnabledEnv(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if !cfg.CommitmentCount.Enabled {
		t.Fatal("CommitmentCount.Enabled = false, want default true")
	}

	t.Setenv("COMMITMENT_COUNT_ENABLED", "false")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.CommitmentCount.Enabled {
		t.Fatal("CommitmentCount.Enabled = true, want env override false")
	}
}

func TestBlockSyncIntervalEnv(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("BLOCK_SYNC_INTERVAL", "250ms")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.HA.BlockSyncInterval != 250*time.Millisecond {
		t.Fatalf("BlockSyncInterval = %s, want 250ms", cfg.HA.BlockSyncInterval)
	}
}

func TestMongoWriteConcernEnvOverrides(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")
	t.Setenv("MONGODB_WRITE_CONCERN", "1")
	t.Setenv("MONGODB_WRITE_JOURNAL", "false")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.Database.WriteConcern != "1" {
		t.Fatalf("Database.WriteConcern = %q, want 1", cfg.Database.WriteConcern)
	}
	if cfg.Database.WriteJournal {
		t.Fatal("Database.WriteJournal = true, want false")
	}
}

func TestSMTEnvParsing(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")
	t.Setenv("SMT_BACKEND", "rocksdb")
	t.Setenv("SMT_DISK_PATH", "/tmp/aggr-smt")
	t.Setenv("SMT_ROCKSDB_CACHE_MB", "2048")
	t.Setenv("SMT_ROCKSDB_BG_JOBS", "8")
	t.Setenv("SMT_ROCKSDB_SUBCOMPACTIONS", "4")
	t.Setenv("SMT_ROCKSDB_BLOOM_BITS", "10.5")
	t.Setenv("SMT_ROCKSDB_MEMTABLE_MB", "128")
	t.Setenv("SMT_MATERIALIZE_WORKERS", "32")
	t.Setenv("SMT_NODE_KEY_FORMAT", "prefix-major")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.SMT.Backend != SMTBackendRocksDB {
		t.Fatalf("SMT.Backend = %q, want rocksdb", cfg.SMT.Backend)
	}
	if cfg.SMT.DiskPath != "/tmp/aggr-smt" ||
		cfg.SMT.RocksDBCacheMB != 2048 ||
		cfg.SMT.RocksDBBGJobs != 8 ||
		cfg.SMT.RocksDBSubcompactions != 4 ||
		cfg.SMT.RocksDBBloomBits != 10.5 ||
		cfg.SMT.RocksDBMemTableMB != 128 ||
		cfg.SMT.MaterializeWorkers != 32 ||
		cfg.SMT.NodeKeyFormat != "prefix-major" {
		t.Fatalf("unexpected SMT config: %+v", cfg.SMT)
	}
}

func TestRedisSentinelEnvParsing(t *testing.T) {
	t.Setenv("REDIS_SENTINEL_ADDRS", "sentinel-1:26379, sentinel-2:26379 ,sentinel-3:26379")
	t.Setenv("REDIS_MASTER_NAME", "mymaster")
	t.Setenv("REDIS_SENTINEL_PASSWORD", "sentpass")
	t.Setenv("REDIS_SENTINEL_USERNAME", "sentuser")
	t.Setenv("REDIS_PASSWORD", "datapass")

	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}

	wantAddrs := []string{"sentinel-1:26379", "sentinel-2:26379", "sentinel-3:26379"}
	if !reflect.DeepEqual(cfg.Redis.SentinelAddrs, wantAddrs) {
		t.Errorf("SentinelAddrs = %v, want %v", cfg.Redis.SentinelAddrs, wantAddrs)
	}
	if cfg.Redis.MasterName != "mymaster" {
		t.Errorf("MasterName = %q, want %q", cfg.Redis.MasterName, "mymaster")
	}
	if cfg.Redis.SentinelPassword != "sentpass" {
		t.Errorf("SentinelPassword = %q, want %q", cfg.Redis.SentinelPassword, "sentpass")
	}
	if cfg.Redis.SentinelUsername != "sentuser" {
		t.Errorf("SentinelUsername = %q, want %q", cfg.Redis.SentinelUsername, "sentuser")
	}
	if cfg.Redis.Password != "datapass" {
		t.Errorf("Password = %q, want %q", cfg.Redis.Password, "datapass")
	}
}

func TestRedisSentinelDefaults(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}

	if len(cfg.Redis.SentinelAddrs) != 0 {
		t.Errorf("SentinelAddrs default = %v, want empty", cfg.Redis.SentinelAddrs)
	}
	if cfg.Redis.MasterName != "" {
		t.Errorf("MasterName default = %q, want empty", cfg.Redis.MasterName)
	}
}

func TestGetEnvStringSliceOrDefault(t *testing.T) {
	t.Run("unset returns default", func(t *testing.T) {
		def := []string{"a", "b"}
		got := getEnvStringSliceOrDefault("UNICITY_TEST_UNSET_VAR", def)
		if !reflect.DeepEqual(got, def) {
			t.Errorf("got %v, want %v", got, def)
		}
	})

	t.Run("trims and splits", func(t *testing.T) {
		t.Setenv("UNICITY_TEST_SLICE", " a , b,c ,, d ")
		got := getEnvStringSliceOrDefault("UNICITY_TEST_SLICE", nil)
		want := []string{"a", "b", "c", "d"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})

	t.Run("only commas returns default", func(t *testing.T) {
		t.Setenv("UNICITY_TEST_SLICE_EMPTY", " , , ")
		def := []string{"x"}
		got := getEnvStringSliceOrDefault("UNICITY_TEST_SLICE_EMPTY", def)
		if !reflect.DeepEqual(got, def) {
			t.Errorf("got %v, want %v", got, def)
		}
	})
}

func TestProcessingConfigRequestTTL(t *testing.T) {
	if got := (ProcessingConfig{}).RequestTTL(); got != time.Hour {
		t.Fatalf("zero-value request TTL = %s, want 1h", got)
	}
	configured := ProcessingConfig{DefaultRequestTTL: 90 * time.Minute}
	if got := configured.RequestTTL(); got != 90*time.Minute {
		t.Fatalf("configured request TTL = %s, want 90m", got)
	}
}

// The aggregation layer is the fixed partition: a shard configuration of another one is refused at startup.
func TestConfigValidateRefusesAnotherPartition(t *testing.T) {
	cfg := validBFTShardTestConfig(t)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.BFT.ShardConf.PartitionID = api.AggregationPartitionID + 1
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "aggregation partition is 7") {
		t.Fatalf("another partition accepted or wrong error: %v", err)
	}
	cfg.BFT.ShardConf.PartitionID = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("partition 0 accepted")
	}
}

func TestUTBConfig(t *testing.T) {
	pin := "0x" + strings.Repeat("ab", 32)
	bft := func(network bfttypes.NetworkID) BFTConfig {
		return BFTConfig{Enabled: true, BootstrapAddresses: []string{"/ip4/127.0.0.1/tcp/26662/p2p/16Uiu2HAm6eQMr2sQVbcWZsPPbpc2Su7AnnMVGHpC23PUzGTAATnp"}, ShardConf: &bfttypes.PartitionDescriptionRecord{NetworkID: network, PartitionID: api.AggregationPartitionID}}
	}
	cases := []struct {
		name    string
		bft     *BFTConfig
		utb     UTBConfig
		network bfttypes.NetworkID
		err     string
	}{
		{name: "off", utb: UTBConfig{}},
		{name: "file without pin", utb: UTBConfig{BundleFile: "b.cbor", ExpectedNetwork: 5}, err: "must be set together"},
		{name: "pin without file", utb: UTBConfig{GenesisID: pin, ExpectedNetwork: 5}, err: "must be set together"},
		{name: "pin not hex", utb: UTBConfig{BundleFile: "b", GenesisID: "0xzz", ExpectedNetwork: 5}, err: "UTB_GENESIS_ID"},
		{name: "pin too short", utb: UTBConfig{BundleFile: "b", GenesisID: "0xabcd", ExpectedNetwork: 5}, err: "UTB_GENESIS_ID"},
		{name: "mirror without an expected network", utb: UTBConfig{BundleFile: "b", GenesisID: pin}, err: "UTB_EXPECTED_NETWORK is required"},
		{name: "mirror with an expected network", utb: UTBConfig{BundleFile: "b", GenesisID: pin, ExpectedNetwork: 5}, network: 5},
		{name: "the network comes from the BFT shard configuration", bft: ptr(bft(7)), utb: UTBConfig{BundleFile: "b", GenesisID: pin}, network: 7},
		{name: "an explicit network that agrees", bft: ptr(bft(7)), utb: UTBConfig{BundleFile: "b", GenesisID: pin, ExpectedNetwork: 7}, network: 7},
		{name: "an explicit network that differs from BFT", bft: ptr(bft(7)), utb: UTBConfig{BundleFile: "b", GenesisID: pin, ExpectedNetwork: 5}, err: "differs"},
	}
	for _, c := range cases {
		cfg := validTestConfig()
		if c.bft != nil {
			cfg.BFT = *c.bft
		}
		cfg.UTB = c.utb
		err := cfg.Validate()
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%s: got %v, want an error containing %q", c.name, err, c.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if c.utb.Enabled() {
			got, err := cfg.UTBNetwork()
			if err != nil || got != c.network {
				t.Errorf("%s: network %d, %v; want %d", c.name, got, err, c.network)
			}
			p, err := cfg.UTB.Pin()
			if err != nil || p[0] != 0xab || p[31] != 0xab {
				t.Errorf("%s: pin %x, %v", c.name, p, err)
			}
		}
	}
}

func ptr[T any](v T) *T { return &v }

func TestUTBExpectedNetworkIsARangeCheckedNumber(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  uint16
		err   bool
	}{
		{value: "", want: 0},
		{value: "5", want: 5},
		{value: "65535", want: 65535},
		{value: "65536", err: true},
		{value: "65537", err: true}, // not network 1
		{value: "65541", err: true}, // not network 5
		{value: "4294967297", err: true},
		{value: "-1", err: true},
		{value: "abc", err: true}, // not a silent 0
		{value: "1.5", err: true},
		{value: " 5", err: true},
		{value: "0x5", err: true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got, err := parseExpectedNetwork(tc.value)
			if tc.err {
				if err == nil {
					t.Fatalf("parseExpectedNetwork(%q) = %d, want an error", tc.value, got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("parseExpectedNetwork(%q) = %d, %v, want %d", tc.value, got, err, tc.want)
			}
		})
	}
}

// Load refuses the value instead of starting with another network.
func TestLoadRefusesAnUnusableUTBExpectedNetwork(t *testing.T) {
	t.Setenv("BFT_ENABLED", "false")
	t.Setenv("BFT_ALLOW_STUB", "true")
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")
	for _, v := range []string{"65537", "abc"} {
		t.Setenv("UTB_EXPECTED_NETWORK", v)
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "UTB_EXPECTED_NETWORK") {
			t.Fatalf("Load with UTB_EXPECTED_NETWORK=%q: err = %v, want the variable named", v, err)
		}
	}
	t.Setenv("UTB_EXPECTED_NETWORK", "5")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load with UTB_EXPECTED_NETWORK=5: %v", err)
	}
	if cfg.UTB.ExpectedNetwork != 5 {
		t.Fatalf("ExpectedNetwork = %d, want 5", cfg.UTB.ExpectedNetwork)
	}
}

func testShardConf(epoch, epochStart uint64) *bfttypes.PartitionDescriptionRecord {
	return &bfttypes.PartitionDescriptionRecord{Version: 1, NetworkID: 3, PartitionID: api.AggregationPartitionID,
		PartitionTypeID: 7, TypeIDLen: 8, UnitIDLen: 256, Epoch: epoch, EpochStart: epochStart}
}

func validStandaloneBFTTestConfig() *Config {
	cfg := validTestConfig()
	cfg.BFT.Enabled = true
	cfg.BFT.BootstrapAddresses = []string{"/ip4/127.0.0.1/tcp/26662/p2p/16Uiu2HAm6eQMr2sQVbcWZsPPbpc2Su7AnnMVGHpC23PUzGTAATnp"}
	cfg.BFT.ShardConf = testShardConf(0, 1)
	return cfg
}

// The next shard configuration must be the successor of the current one.
func TestTheNextShardConfigurationMustBeTheSuccessor(t *testing.T) {
	cfg := validStandaloneBFTTestConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() without a next configuration returned error: %v", err)
	}
	cfg.BFT.NextShardConf = testShardConf(1, 100)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() with the successor returned error: %v", err)
	}

	for name, mutate := range map[string]func(next *bfttypes.PartitionDescriptionRecord){
		"same epoch":             func(next *bfttypes.PartitionDescriptionRecord) { next.Epoch = 0 },
		"epoch skipped":          func(next *bfttypes.PartitionDescriptionRecord) { next.Epoch = 2 },
		"epoch start not later":  func(next *bfttypes.PartitionDescriptionRecord) { next.EpochStart = 1 },
		"another network":        func(next *bfttypes.PartitionDescriptionRecord) { next.NetworkID = 4 },
		"another partition":      func(next *bfttypes.PartitionDescriptionRecord) { next.PartitionID = 8 },
		"another partition type": func(next *bfttypes.PartitionDescriptionRecord) { next.PartitionTypeID = 8 },
		"another shard": func(next *bfttypes.PartitionDescriptionRecord) {
			next.ShardID = shardIDFromHex(t, "0x40")
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validStandaloneBFTTestConfig()
			cfg.BFT.NextShardConf = testShardConf(1, 100)
			mutate(cfg.BFT.NextShardConf)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "BFT_NEXT_SHARD_CONF_FILE is not the successor") {
				t.Fatalf("Validate() = %v, want the next configuration refused", err)
			}
		})
	}

	t.Run("without a current configuration", func(t *testing.T) {
		cfg := validStandaloneBFTTestConfig()
		cfg.BFT.ShardConf = nil
		cfg.BFT.NextShardConf = testShardConf(1, 100)
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "BFT_NEXT_SHARD_CONF_FILE needs BFT_SHARD_CONF_FILE") {
			t.Fatalf("Validate() = %v, want the next configuration refused", err)
		}
	})
}

func writeJSON(t *testing.T, dir, name string, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// BFT_NEXT_SHARD_CONF_FILE is optional; when set, Load reads it and refuses one that is not the successor.
func TestLoadReadsTheNextShardConfiguration(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DISABLE_HIGH_AVAILABILITY", "true")
	t.Setenv("BFT_ENABLED", "true")
	t.Setenv("BFT_BOOTSTRAP_ADDRESSES", "/ip4/127.0.0.1/tcp/26662/p2p/16Uiu2HAm6eQMr2sQVbcWZsPPbpc2Su7AnnMVGHpC23PUzGTAATnp")
	t.Setenv("BFT_TRUST_BASE_FILES", writeJSON(t, dir, "trust-base.json", bfttypes.RootTrustBaseV1{Version: 1}))
	t.Setenv("BFT_SHARD_CONF_FILE", writeJSON(t, dir, "shard-conf-7_0.json", testShardConf(0, 1)))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load without a next configuration: %v", err)
	}
	if cfg.BFT.NextShardConf != nil {
		t.Fatalf("NextShardConf = %+v, want none", cfg.BFT.NextShardConf)
	}

	t.Setenv("BFT_NEXT_SHARD_CONF_FILE", writeJSON(t, dir, "shard-conf-7_1.json", testShardConf(1, 100)))
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load with the next configuration: %v", err)
	}
	if cfg.BFT.NextShardConf == nil || cfg.BFT.NextShardConf.Epoch != 1 || cfg.BFT.NextShardConf.EpochStart != 100 {
		t.Fatalf("NextShardConf = %+v, want epoch 1 from epoch start 100", cfg.BFT.NextShardConf)
	}

	t.Setenv("BFT_NEXT_SHARD_CONF_FILE", writeJSON(t, dir, "shard-conf-7_2.json", testShardConf(2, 200)))
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "BFT_NEXT_SHARD_CONF_FILE is not the successor") {
		t.Fatalf("Load with a configuration that is not the successor = %v, want it refused", err)
	}

	t.Setenv("BFT_NEXT_SHARD_CONF_FILE", filepath.Join(dir, "missing.json"))
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "next shard configuration") {
		t.Fatalf("Load with a missing next configuration file = %v, want it refused", err)
	}

	// JSON null loads as no configuration; it must not pass as "no next configuration".
	t.Setenv("BFT_NEXT_SHARD_CONF_FILE", writeJSON(t, dir, "null.json", nil))
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "holds no configuration") {
		t.Fatalf("Load with a next configuration file holding null = %v, want it refused", err)
	}
}

// With BFT disabled, a standalone or parent node runs the BFT stub, whose certificates are synthetic and
// unsigned: it needs the explicit BFT_ALLOW_STUB. A child never runs the stub and needs nothing.
func TestTheBFTStubNeedsAnExplicitOptIn(t *testing.T) {
	for _, mode := range []ShardingMode{ShardingModeStandalone, ShardingModeParent} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := validTestConfig()
			cfg.Sharding.Mode = mode
			cfg.BFT.AllowStub = false
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "set BFT_ALLOW_STUB=true") {
				t.Fatalf("Validate() without the opt-in = %v, want the stub refusal naming BFT_ALLOW_STUB", err)
			}
			cfg.BFT.AllowStub = true
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() with the opt-in returned error: %v", err)
			}
		})
	}

	t.Run("child", func(t *testing.T) {
		cfg := validTestConfig()
		cfg.Sharding.Mode = ShardingModeChild
		cfg.Sharding.Child.ParentRpcAddr = "http://localhost:3009"
		cfg.Sharding.Child.ShardID = 2
		cfg.Sharding.Child.ParentPollTimeout = time.Second
		cfg.Sharding.Child.ParentPollInterval = time.Second
		cfg.BFT.AllowStub = false
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() for a child without the opt-in returned error: %v", err)
		}
	})

	// The README's test setup: nothing else is needed.
	t.Run("environment", func(t *testing.T) {
		t.Setenv("BFT_ENABLED", "false")
		for _, value := range []string{"", "false"} {
			t.Setenv("BFT_ALLOW_STUB", value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "BFT_ALLOW_STUB") {
				t.Fatalf("Load with BFT_ALLOW_STUB=%q = %v, want the stub refusal", value, err)
			}
		}
		t.Setenv("BFT_ALLOW_STUB", "true")
		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load with BFT_ALLOW_STUB=true returned error: %v", err)
		}
		if !cfg.BFT.AllowStub {
			t.Fatal("BFT.AllowStub = false, want true")
		}
	})
}
