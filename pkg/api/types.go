// Package api provides public JSON-RPC request and response types for the Unicity Aggregator.
// These types can be imported and used by clients to interact with the aggregator service.
package api

import (
	"bytes"
	"crypto"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"time"

	"github.com/unicitynetwork/bft-go-base/types"
)

type ShardID = int

// Timestamp wraps time.Time for consistent JSON serialization
type Timestamp struct {
	time.Time
}

// NewTimestamp creates a new Timestamp
func NewTimestamp(t time.Time) *Timestamp {
	return &Timestamp{Time: t}
}

// Now creates a Timestamp for current time
func Now() *Timestamp {
	return &Timestamp{Time: time.Now()}
}

// MarshalJSON implements json.Marshaler
func (t *Timestamp) MarshalJSON() ([]byte, error) {
	// Use Unix timestamp in milliseconds as string
	millis := t.Time.UnixMilli()
	return json.Marshal(strconv.FormatInt(millis, 10))
}

// UnmarshalJSON implements json.Unmarshaler
func (t *Timestamp) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}

	millis, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid timestamp: %w", err)
	}

	t.Time = time.UnixMilli(millis)
	return nil
}

// AggregatorRecord represents a finalized certification request with proof data
type AggregatorRecord struct {
	StateID           StateID           `json:"stateId"`
	CertificationData CertificationData `json:"certificationData"`
	// ReferenceTime is the reference time of the round this record's leaf was
	// created in. A verifier needs it to reproduce the certified leaf value,
	// LeafValue(CertificationData.TransactionHash, ReferenceTime), so it is part
	// of the record rather than something to be recovered from a later proof.
	ReferenceTime         uint64     `json:"referenceTime"`
	AggregateRequestCount uint64     `json:"aggregateRequestCount,omitempty,string"`
	BlockNumber           *BigInt    `json:"blockNumber"`
	LeafIndex             *BigInt    `json:"leafIndex"`
	CreatedAt             *Timestamp `json:"createdAt"`
	// FinalizedAt is intentionally absent. Nothing persists a finalization
	// timestamp: models.Block.CreatedAt is stamped when the block is
	// constructed at proposal time, before the certification request is sent to
	// BFT, so returning it would underreport finalization by the whole BFT
	// round trip. Adding a real one means persisting it on the block at
	// finalization; until then the field is omitted rather than wrong.
}

// Block represents a blockchain block
type Block struct {
	Index               *BigInt                  `json:"index"`
	ChainID             string                   `json:"chainId"`
	ShardID             ShardID                  `json:"shardId"`
	Version             string                   `json:"version"`
	ForkID              string                   `json:"forkId"`
	RootHash            HexBytes                 `json:"rootHash"`
	PreviousBlockHash   HexBytes                 `json:"previousBlockHash"`
	NoDeletionProofHash HexBytes                 `json:"noDeletionProofHash"`
	CreatedAt           *Timestamp               `json:"createdAt"`
	UnicityCertificate  HexBytes                 `json:"unicityCertificate"`
	ParentFragment      *ParentInclusionFragment `json:"parentFragment,omitempty"`    // child mode only
	ParentBlockNumber   uint64                   `json:"parentBlockNumber,omitempty"` // child mode only
}

// NoDeletionProof represents a no-deletion proof
type NoDeletionProof struct {
	Proof     HexBytes   `json:"proof"`
	CreatedAt *Timestamp `json:"createdAt"`
}

// NewNoDeletionProof creates a new no-deletion proof
func NewNoDeletionProof(proof HexBytes) *NoDeletionProof {
	return &NoDeletionProof{
		Proof:     proof,
		CreatedAt: Now(),
	}
}

// JSON-RPC Request and Response Types

// GetInclusionProofRequestV2 represents the get_inclusion_proof JSON-RPC request
type GetInclusionProofRequestV2 struct {
	StateID StateID `json:"stateId"`
	// IncludeStatus opts in to {"proof": <unchanged result>, "status": <hint>, "recordBlockNumber"?: <n>}
	// (see IncludedProofStatusResponse). Without it the result is exactly the v2 hex-CBOR string.
	// Old servers ignore the field, so a string result means "status unsupported".
	IncludeStatus bool `json:"includeStatus,omitempty"`

	// WaitMs is the optional long-poll wait (see ScanWaitMs). It is decoded by the handler, not
	// by encoding/json, so that the legacy permissive decoding is unchanged. Reserved: it is
	// validated but not yet acted upon.
	WaitMs WaitMs `json:"-"`
}

// GetInclusionProofResponseV2 represents the get_inclusion_proof JSON-RPC response
type GetInclusionProofResponseV2 struct {
	_              struct{}          `cbor:",toarray"`
	BlockNumber    uint64            `json:"blockNumber"`
	InclusionProof *InclusionProofV2 `json:"inclusionProof"`
}

// InclusionProofV2 is the canonical v2 inclusion proof payload.
//
// Wire form: CBOR tag InclusionProofTag wrapping a 5-element toarray:
//
//	#InclusionProofTag ([
//	  version: uint,
//	  certificationDataOrNull,
//	  referenceTime: uint | null,
//	  certificateBytes: bstr,   // InclusionCert or ExclusionCert raw wire form
//	  unicityCertificate: raw CBOR
//	])
//
// Discriminator:
//   - CertificationData != nil → inclusion. CertificateBytes is an
//     InclusionCert wire payload. The SMT key comes from the outer RPC
//     request (stateId); the leaf value is
//     LeafValue(CertificationData.TransactionHash, ReferenceTime).
//
// ReferenceTime is the reference time of the round the leaf was created in. It
// cannot be recovered from the embedded certificate: proofs are served against
// the current certified root, whose input record time is that of the latest
// round rather than the one the leaf was created under.
//   - CertificationData == nil → non-inclusion. CertificateBytes is an
//     ExclusionCert wire payload. Non-inclusion verification is not yet
//     implemented in Go.
//
// The expected SMT root is ALWAYS taken from UC.IR.h (input record hash
// of the embedded Unicity Certificate). No root field appears here.
//
// See docs/inclusion-proof-wire.md for the frozen specification.
type InclusionProofV2 struct {
	_                  struct{}           `cbor:",toarray"`
	Version            types.Version      `json:"version"`
	CertificationData  *CertificationData `json:"certificationData"`
	ReferenceTime      *uint64            `json:"referenceTime"`
	CertificateBytes   HexBytes           `json:"certificateBytes"`
	UnicityCertificate types.RawCBOR      `json:"unicityCertificate"`
}

func (p *InclusionProofV2) GetVersion() types.Version {
	if p != nil && p.Version > 0 {
		return p.Version
	}
	return 1
}

func (p *InclusionProofV2) MarshalCBOR() ([]byte, error) {
	type alias InclusionProofV2
	cp := *p
	if cp.Version == 0 {
		cp.Version = 1
	}
	return types.Cbor.MarshalTaggedValue(InclusionProofTag, (*alias)(&cp))
}

func (p *InclusionProofV2) UnmarshalCBOR(data []byte) error {
	type alias InclusionProofV2
	return types.UnmarshalTaggedVersioned(InclusionProofTag, 1, data, (*alias)(p), p)
}

// ParentInclusionFragment is the internal parent-tree proof fragment stored on
// finalized child blocks and returned by get_shard_proof. CertificateBytes
// uses the same bitmap+sibling wire shape as InclusionCert; ShardLeafValue is
// the parent leaf value proven by that fragment and must equal the child SMT
// root before later composition.
type ParentInclusionFragment struct {
	CertificateBytes HexBytes `json:"certificateBytes"`
	ShardLeafValue   HexBytes `json:"shardLeafValue"`
}

func (f *ParentInclusionFragment) Verify(shardID ShardID, keyLength int, expectedLeafValue, expectedRoot []byte, algo HashAlgorithm) error {
	if f == nil {
		return errors.New("missing parent fragment")
	}
	if len(f.ShardLeafValue) != SiblingSize {
		return fmt.Errorf("invalid parent fragment shard leaf value length: got %d, want %d", len(f.ShardLeafValue), SiblingSize)
	}
	if !bytes.Equal(f.ShardLeafValue, expectedLeafValue) {
		return errors.New("parent fragment shard leaf value does not match expected child root")
	}

	var cert InclusionCert
	if err := cert.UnmarshalBinary(f.CertificateBytes); err != nil {
		return fmt.Errorf("failed to decode parent fragment cert: %w", err)
	}

	path := big.NewInt(int64(shardID))
	key, err := PathToFixedBytes(path, keyLength)
	if err != nil {
		return fmt.Errorf("failed to derive parent fragment key: %w", err)
	}

	return verifyBitmapPath(&cert.Bitmap, cert.Siblings, key, f.ShardLeafValue, expectedRoot, algo)
}

type RootShardInclusionProof struct {
	ParentFragment     *ParentInclusionFragment `json:"parentFragment,omitempty"`
	UnicityCertificate HexBytes                 `json:"unicityCertificate"`
	BlockNumber        uint64                   `json:"blockNumber,omitempty"`
}

// ErrNotSupported is returned for a method this aggregator does not implement. It is never
// answered with a placeholder result: a caller that gets a proof must be able to rely on it.
var ErrNotSupported = errors.New("not supported")

// GetNoDeletionProofResponse represents the get_no_deletion_proof JSON-RPC response
type GetNoDeletionProofResponse struct {
	NoDeletionProof *NoDeletionProof `json:"noDeletionProof"`
}

// GetBlockHeightResponse represents the get_block_height JSON-RPC response
type GetBlockHeightResponse struct {
	BlockNumber *BigInt `json:"blockNumber"`
	// Commitments is the shard's count of certified leaves since genesis, as
	// reported by the aggregator. Omitted when the shard has no counter.
	Commitments *CommitmentCount `json:"commitments,omitempty"`
}

// CommitmentCount is the number of distinct certified states (leaves) on this
// shard since genesis, up to and including block CountedThroughBlock.
type CommitmentCount struct {
	Count               *BigInt `json:"count"`
	CountedThroughBlock *BigInt `json:"countedThroughBlock"`
}

// GetBlockRequest represents the get_block JSON-RPC request
type GetBlockRequest struct {
	BlockNumber interface{} `json:"blockNumber"` // Can be number, string, or "latest"
}

// GetBlockResponse represents the get_block JSON-RPC response
type GetBlockResponse struct {
	Block            *Block `json:"block"`
	TotalCommitments uint64 `json:"totalCommitments,string"`
}

// GetBlockRecords represents the get_block_records JSON-RPC request
type GetBlockRecords struct {
	BlockNumber *BigInt `json:"blockNumber"`
}

// GetBlockRecordsResponse represents the get_block_records JSON-RPC response
type GetBlockRecordsResponse struct {
	AggregatorRecords []*AggregatorRecord `json:"aggregatorRecords"`
}

// Status constants for SubmitShardRootResponse
const (
	ShardRootStatusSuccess         = "SUCCESS"
	ShardRootStatusInvalidShardID  = "INVALID_SHARD_ID"
	ShardRootStatusInvalidRootHash = "INVALID_ROOT_HASH"
	ShardRootStatusInternalError   = "INTERNAL_ERROR"
	ShardRootStatusNotLeader       = "NOT_LEADER"
	ShardRootStatusNotReady        = "NOT_READY"
)

// Health status values returned by the health endpoint.
const (
	HealthStatusOk        = "ok"
	HealthStatusUnhealthy = "unhealthy"
	HealthStatusDegraded  = "degraded"
)

// Health role values returned by the health endpoint.
const (
	HealthRoleLeader           = "leader"
	HealthRoleFollower         = "follower"
	HealthRoleStandalone       = "standalone"
	HealthRoleParentLeader     = "parent-leader"
	HealthRoleParentFollower   = "parent-follower"
	HealthRoleParentStandalone = "parent-standalone"
)

// SubmitShardRootRequest represents the submit_shard_root JSON-RPC request
type SubmitShardRootRequest struct {
	ShardID  ShardID  `json:"shardId"`
	RootHash HexBytes `json:"rootHash"` // Raw root hash from child SMT
}

// SubmitShardRootResponse represents the submit_shard_root JSON-RPC response
type SubmitShardRootResponse struct {
	Status string `json:"status"` // "SUCCESS", "INVALID_SHARD_ID", "INVALID_ROOT_HASH", etc.
}

// GetShardProofRequest represents the get_shard_proof JSON-RPC request
type GetShardProofRequest struct {
	ShardID ShardID `json:"shardId"`
}

// GetShardProofResponse represents the get_shard_proof JSON-RPC response
type GetShardProofResponse struct {
	ParentFragment     *ParentInclusionFragment `json:"parentFragment,omitempty"` // native parent fragment for child v2 composition
	UnicityCertificate HexBytes                 `json:"unicityCertificate"`       // Unicity Certificate from the finalized block
	BlockNumber        uint64                   `json:"blockNumber,omitempty"`
}

// HealthStatus represents the health status of the service
type HealthStatus struct {
	Status   string            `json:"status"`
	Role     string            `json:"role"`
	ServerID string            `json:"serverId"`
	Sharding Sharding          `json:"sharding"`
	Details  map[string]string `json:"details,omitempty"`
}

// NewHealthStatus creates a new health status
func NewHealthStatus(role, serverID string) *HealthStatus {
	return &HealthStatus{
		Status:   HealthStatusOk,
		Role:     role,
		ServerID: serverID,
		Details:  make(map[string]string),
	}
}

// AddDetail adds a detail to the health status
func (h *HealthStatus) AddDetail(key, value string) {
	if h.Details == nil {
		h.Details = make(map[string]string)
	}
	h.Details[key] = value
}

func (r *RootShardInclusionProof) IsValid(shardID ShardID, keyLength int, shardRootHash HexBytes) bool {
	if r == nil || len(r.UnicityCertificate) == 0 || r.ParentFragment == nil {
		return false
	}
	rootRaw, err := ucInputRecordHashRaw(r.UnicityCertificate)
	if err != nil {
		return false
	}
	return r.ParentFragment.Verify(shardID, keyLength, shardRootHash, rootRaw, InclusionProofV2HashAlgorithm) == nil
}

type Sharding struct {
	Mode       string `json:"mode"`
	ShardIDLen int    `json:"shardIdLen"`
	ShardID    int    `json:"shardId"`
	// BFTShardID is the MSB-first bit-string (e.g. "0" or "101") of the BFT
	// shard in bft-shard mode; empty in other modes. Populated separately
	// from ShardIDLen/ShardID because a bit-string does not fit in an int.
	BFTShardID string `json:"bftShardId,omitempty"`
}

// MarshalJSON marshals the request to CBOR and then hex encodes it, returning the result as a JSON string.
func (c *GetInclusionProofResponseV2) MarshalJSON() ([]byte, error) {
	cborBytes, err := types.Cbor.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal to CBOR: %w", err)
	}
	return HexBytes(cborBytes).MarshalJSON()
}

// UnmarshalJSON expects a hex-encoded CBOR string, decodes it, and then unmarshals the CBOR data.
func (c *GetInclusionProofResponseV2) UnmarshalJSON(data []byte) error {
	var hb HexBytes
	if err := json.Unmarshal(data, &hb); err != nil {
		return fmt.Errorf("failed to unmarshal JSON to HexBytes: %w", err)
	}
	return types.Cbor.Unmarshal(hb, c)
}

// InclusionProofV2HashAlgorithm is the SMT hash algorithm locked in by the
// v2 inclusion proof wire contract. It is fixed to SHA-256; changing it
// requires a format version bump.
const InclusionProofV2HashAlgorithm = SHA256

// VerifierContext carries the trust base and expected shard identity a
// verifier needs to certify a v2 inclusion proof. TrustBase and
// ExpectedShardID are required; ShardConfHash is optional (nil skips the
// cross-check against UC.ShardConfHash). The partition is always
// AggregationPartitionID.
type VerifierContext struct {
	TrustBase types.RootTrustBase
	// PartitionID is deprecated and only an equality assertion: zero or
	// AggregationPartitionID are accepted, any other value is rejected. It never
	// selects the partition.
	PartitionID     types.PartitionID
	ExpectedShardID types.ShardID
	ShardConfHash   []byte
}

// Verify checks a v2 inclusion proof end-to-end against the outer
// CertificationRequest and VerifierContext: request and state-ID binding, local
// SMT path, certified-shard binding, network binding, and UnicityCertificate
// verification (shard tree → unicity tree → seal).
//
// The nil-guard error strings below are part of the public contract so
// reference verifiers in other languages can pin them.
func (p *InclusionProofV2) Verify(v2 *CertificationRequest, vctx *VerifierContext) error {
	if p == nil {
		return errors.New("nil inclusion proof")
	}
	if v2 == nil {
		return errors.New("nil certification request")
	}
	if vctx == nil {
		return errors.New("nil verifier context")
	}
	if IsNilTrustBase(vctx.TrustBase) {
		return errors.New("nil trust base")
	}
	if vctx.PartitionID != 0 && vctx.PartitionID != AggregationPartitionID {
		return fmt.Errorf("verifier context partition %d is not the aggregation partition %d", vctx.PartitionID, AggregationPartitionID)
	}
	if err := p.CheckRequestBinding(v2); err != nil {
		return err
	}
	rootRaw, err := p.UCInputRecordHashRaw()
	if err != nil {
		return err
	}

	if err := p.VerifyLeafPath(v2, rootRaw); err != nil {
		return err
	}

	key, err := v2.StateID.GetTreeKey()
	if err != nil {
		return fmt.Errorf("failed to derive SMT key from stateId: %w", err)
	}
	var uc types.UnicityCertificate
	if err := types.Cbor.Unmarshal(p.UnicityCertificate, &uc); err != nil {
		return fmt.Errorf("failed to decode unicity certificate: %w", err)
	}
	if uc.ShardTreeCertificate.Shard.Length() > uint(len(key)*8) ||
		!uc.ShardTreeCertificate.Shard.Comparator()(key) {
		return errors.New("stateId does not belong to certified shard")
	}
	if uc.UnicitySeal == nil {
		return errors.New("unicity certificate missing unicity seal")
	}
	if uc.UnicitySeal.NetworkID != vctx.TrustBase.GetNetworkID() {
		return errors.New("unicity seal network does not match trust base")
	}
	if err := uc.Verify(vctx.TrustBase, crypto.SHA256, AggregationPartitionID, vctx.ExpectedShardID, vctx.ShardConfHash); err != nil {
		return fmt.Errorf("unicity certificate verification failed: %w", err)
	}

	return nil
}

// CheckRequestBinding checks that the proof's original certification data is
// the one of the certification request. It is the first stage of Verify and
// is reusable by reference verifiers; it does not look at the certificate.
func (p *InclusionProofV2) CheckRequestBinding(v2 *CertificationRequest) error {
	if p == nil {
		return errors.New("nil inclusion proof")
	}
	if v2 == nil {
		return errors.New("nil certification request")
	}
	if p.CertificationData == nil {
		return ErrExclusionNotImpl
	}
	if len(v2.CertificationData.TransactionHash) == 0 {
		return errors.New("missing certification request transaction hash")
	}
	if !bytes.Equal(
		p.CertificationData.TransactionHash.DataBytes(),
		v2.CertificationData.TransactionHash.DataBytes(),
	) {
		return errors.New("proof certification data transaction hash does not match certification request transaction hash")
	}
	if !equalExpiresAt(p.CertificationData.ExpiresAt, v2.CertificationData.ExpiresAt) {
		return errors.New("proof certification data expiry does not match certification request expiry")
	}
	if p.CertificationData.OwnerPredicate.Engine != v2.CertificationData.OwnerPredicate.Engine ||
		!bytes.Equal(p.CertificationData.OwnerPredicate.Code, v2.CertificationData.OwnerPredicate.Code) ||
		!bytes.Equal(p.CertificationData.OwnerPredicate.Params, v2.CertificationData.OwnerPredicate.Params) {
		return errors.New("proof certification data owner predicate does not match certification request owner predicate")
	}
	if !bytes.Equal(p.CertificationData.SourceStateHash, v2.CertificationData.SourceStateHash) {
		return errors.New("proof certification data source state hash does not match certification request source state hash")
	}
	if !bytes.Equal(p.CertificationData.Witness, v2.CertificationData.Witness) {
		return errors.New("proof certification data witness does not match certification request witness")
	}
	return nil
}

// VerifyLeafPath checks the state ID binding, expiry and that the local SMT
// path folds from the certified leaf to expectedRoot (the raw UC.IR.h). It is
// the second stage of Verify and does not look at the embedded certificate.
func (p *InclusionProofV2) VerifyLeafPath(v2 *CertificationRequest, expectedRoot []byte) error {
	if p == nil {
		return errors.New("nil inclusion proof")
	}
	if v2 == nil {
		return errors.New("nil certification request")
	}
	if p.CertificationData == nil {
		return ErrExclusionNotImpl
	}
	rootRaw := expectedRoot
	var cert InclusionCert
	if err := cert.UnmarshalBinary(p.CertificateBytes); err != nil {
		return fmt.Errorf("failed to decode inclusion cert: %w", err)
	}
	key, err := v2.StateID.GetTreeKey()
	if err != nil {
		return fmt.Errorf("failed to derive SMT key from stateId: %w", err)
	}
	expectedStateID, err := p.CertificationData.CreateStateID()
	if err != nil {
		return fmt.Errorf("failed to derive stateId from certification data: %w", err)
	}
	if !bytes.Equal(key, expectedStateID.DataBytes()) {
		return errors.New("stateId does not match certification data")
	}
	if p.ReferenceTime == nil {
		return errors.New("missing inclusion proof reference time")
	}
	// A request without an explicit deadline was admitted under a service-assigned
	// one, which is not recorded here and is not checked by a later verifier.
	if expiresAt := v2.CertificationData.ExpiresAt; expiresAt != nil && *p.ReferenceTime >= *expiresAt {
		return errors.New("certification request expired")
	}
	value := LeafValue(v2.CertificationData.TransactionHash.DataBytes(), *p.ReferenceTime)
	if err := cert.Verify(key, value, rootRaw, InclusionProofV2HashAlgorithm); err != nil {
		return err
	}
	return nil
}

// UCInputRecordHashRaw decodes the embedded Unicity Certificate and
// returns UC.IR.h as a raw 32-byte hash. Any other length is rejected.
func (p *InclusionProofV2) UCInputRecordHashRaw() ([]byte, error) {
	return ucInputRecordHashRaw(p.UnicityCertificate)
}

func ucInputRecordHashRaw(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("missing unicity certificate")
	}
	var uc types.UnicityCertificate
	if err := types.Cbor.Unmarshal(raw, &uc); err != nil {
		return nil, fmt.Errorf("failed to decode unicity certificate: %w", err)
	}
	if uc.InputRecord == nil {
		return nil, errors.New("unicity certificate missing input record")
	}
	ir := uc.InputRecord.Hash
	if len(ir) != StateTreeKeyLengthBytes {
		return nil, fmt.Errorf("invalid UC.IR.h length: got %d, want %d",
			len(ir), StateTreeKeyLengthBytes)
	}
	return append([]byte(nil), ir...), nil
}

// equalExpiresAt compares two optional request deadlines, treating "absent" as a
// value in its own right rather than as zero.
func equalExpiresAt(a, b *uint64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}
