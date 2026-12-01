package commitmentcount

import (
	"errors"
	"fmt"

	"github.com/unicitynetwork/bft-go-base/types"
)

// inputRecordHashes decodes a stored unicity certificate and returns its
// signed InputRecord's PreviousHash and Hash. These are the only values the
// walk links blocks by: block N follows block P when N's PreviousHash equals
// P's Hash. The block document's own hash fields are unsigned and never used.
func inputRecordHashes(uc []byte) (prev, hash []byte, err error) {
	if len(uc) == 0 {
		// Storage returns a certificate it cannot read as empty.
		return nil, nil, errors.New("the block has no readable unicity certificate")
	}
	var cert types.UnicityCertificate
	if err := types.Cbor.Unmarshal(uc, &cert); err != nil {
		return nil, nil, fmt.Errorf("decoding unicity certificate: %w", err)
	}
	if cert.InputRecord == nil {
		return nil, nil, errors.New("unicity certificate has no input record")
	}
	return cert.InputRecord.PreviousHash, cert.InputRecord.Hash, nil
}
