package yuca

import (
	"crypto/ed25519"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testChallenge = "challenge-123e4567-e89b-42d3-a456-426614174000"

func testHolder(t testing.TB) *identity.Holder {
	t.Helper()
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	holder, err := identity.NewHolder(key)
	require.NoError(t, err)
	return holder
}

func TestAuthPayloadIsLabelThenChallenge(t *testing.T) {
	require.Len(t, testChallenge, authChallengeLen)
	payload, err := authPayload(testChallenge)
	require.NoError(t, err)
	assert.Equal(t, "X_OFF_CHAIN_YUCA_V1\x00"+testChallenge, string(payload))
	assert.Len(t, payload, 20+46)
}

func TestAuthProofVerifiesUnderTheIdentity(t *testing.T) {
	holder := testHolder(t)
	proof, err := authProof(testChallenge, holder.Current())
	require.NoError(t, err)
	assert.Equal(t, testChallenge, proof.GetChallengeToSign())
	assert.Equal(t, holder.PublicKey().String(), proof.GetValidatorPubkey())
	sig, err := solana.SignatureFromBase58(proof.GetSignature())
	require.NoError(t, err)
	payload, _ := authPayload(testChallenge)
	assert.True(t, ed25519.Verify(holder.PublicKey().Bytes(), payload, sig[:]))
}

func TestAuthRefusesAChallengeOfAnotherLength(t *testing.T) {
	holder := testHolder(t)
	for _, challenge := range []string{"", testChallenge[:45], testChallenge + "0", strings.Repeat("x", 100)} {
		_, err := authProof(challenge, holder.Current())
		assert.Error(t, err, "%q", challenge)
	}
}
