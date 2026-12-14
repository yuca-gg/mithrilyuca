// Package yuca connects a validator to a Yuca block builder: the builder
// builds this validator's leader slots while its session is active, and the
// validator builds them itself otherwise.
package yuca

import (
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/identity"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
)

const (
	// authLabel starts every Yuca auth payload, its NUL included.
	authLabel = "X_OFF_CHAIN_YUCA_V1\x00"
	// authChallengeLen is the builder's challenge: "challenge-" and a UUID v4.
	authChallengeLen = 46
)

// authPayload is what the validator signs to answer challenge: the label,
// then the challenge.
func authPayload(challenge string) ([]byte, error) {
	if len(challenge) != authChallengeLen {
		return nil, fmt.Errorf("challenge has %d bytes, want %d", len(challenge), authChallengeLen)
	}
	return []byte(authLabel + challenge), nil
}

// authProof answers challenge with the identity, its pubkey and signature in
// base58.
func authProof(challenge string, key *identity.Keypair) (*typespb.AuthProof, error) {
	payload, err := authPayload(challenge)
	if err != nil {
		return nil, err
	}
	return &typespb.AuthProof{
		ChallengeToSign: challenge,
		ValidatorPubkey: key.PublicKey().String(),
		Signature:       solana.SignatureFromBytes(key.Sign(payload)).String(),
	}, nil
}
