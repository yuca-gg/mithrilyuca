// Package jito connects a validator to a Jito Block Engine and runs its
// bundles in this validator's own leader slots: the Block Engine session
// (packets into the TPU, bundles into the bundle stage, the block builder fee
// info), the bundle stage, and the tip crank that lands before a slot's first
// bundle.
package jito

import (
	"crypto/sha256"
	"encoding/binary"
	"time"

	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
)

const (
	// MaxBundleTransactions is the most packets a bundle carries.
	MaxBundleTransactions = 5
	// V1Prefix starts a v1 transaction, which may use up to 4096 bytes; any
	// other stops at 1232.
	V1Prefix = 0x81
	// advanceNonceAccount is the system program's instruction index.
	advanceNonceAccount = 4
)

// bundle is a Block Engine bundle as the stage holds it: parsed, verified and
// checked.
type bundle struct {
	txs []*solana.Transaction
	// messageHashes are the transactions' message hashes, which the bank's
	// status cache keys on.
	messageHashes [][32]byte
	// key identifies the bundle by its transactions' signatures.
	key     [32]byte
	arrival time.Time
}

// rejection is why the intake refused a Block Engine bundle.
type rejection int

const (
	accepted rejection = iota
	// malformed: no packet, over five, a discarded or empty one, or one that
	// does not parse.
	malformed
	// badSignature: a signature does not verify.
	badSignature
	// duplicateTransaction: two of its transactions have one message.
	duplicateTransaction
	// blocklisted: a transaction names the tip payment program, which only
	// this validator's crank may call in its blocks.
	blocklisted
)

// ParsePacket parses one wire transaction, refusing one over its version's
// size and a v1 transaction while v1 is off.
func ParsePacket(data []byte, txV1Enabled sigverify.TxV1Enabled) (*solana.Transaction, bool) {
	limit := txverify.MaxLegacyTransactionSize
	v1 := len(data) > 0 && data[0] == V1Prefix
	if v1 {
		limit = solana.MaxTransactionSizeV1
	}
	if len(data) == 0 || len(data) > limit || (v1 && (txV1Enabled == nil || !txV1Enabled())) {
		return nil, false
	}
	tx, err := sigverify.ParseTx(data)
	if err != nil || (tx.Message.GetVersion() == solana.MessageVersionV1) != v1 {
		return nil, false
	}
	return tx, true
}

// intake parses and checks Block Engine bundles. It is not safe for
// concurrent use.
type intake struct {
	txV1Enabled sigverify.TxV1Enabled
	// blocked is the tip payment program; the zero key blocks nothing.
	blocked  solana.PublicKey
	verifier txverify.BatchVerifier
}

// parse checks one bundle as jito-solana's bundle storage does: one to five
// packets, none discarded, every one parsing and verifying, no transaction
// twice, none naming the tip payment program.
func (in *intake) parse(wire *bundlepb.Bundle, arrival time.Time) (*bundle, rejection) {
	packets := wire.GetPackets()
	if len(packets) == 0 || len(packets) > MaxBundleTransactions {
		return nil, malformed
	}
	b := &bundle{
		txs:           make([]*solana.Transaction, len(packets)),
		messageHashes: make([][32]byte, len(packets)),
		arrival:       arrival,
	}
	for i, p := range packets {
		if p.GetMeta().GetFlags().GetDiscard() {
			return nil, malformed
		}
		tx, ok := ParsePacket(p.GetData(), in.txV1Enabled)
		if !ok {
			return nil, malformed
		}
		b.txs[i] = tx
	}
	errs := make([]error, len(b.txs))
	in.verifier.Verify(b.txs, errs)
	for _, err := range errs {
		if err != nil {
			return nil, badSignature
		}
	}
	keyHash := sha256.New()
	for i, tx := range b.txs {
		hash, err := replay.TransactionMessageHash(tx)
		if err != nil {
			return nil, malformed
		}
		for _, seen := range b.messageHashes[:i] {
			if seen == hash {
				return nil, duplicateTransaction
			}
		}
		b.messageHashes[i] = hash
		if !in.blocked.IsZero() && tx.Message.AccountKeys.Contains(in.blocked) {
			return nil, blocklisted
		}
		for _, sig := range tx.Signatures {
			keyHash.Write(sig[:])
		}
	}
	keyHash.Sum(b.key[:0])
	return b, accepted
}

// usesNonce: tx's first instruction advances a durable nonce, so its
// blockhash is the nonce and need not be recent.
func usesNonce(tx *solana.Transaction) bool {
	if len(tx.Message.Instructions) == 0 {
		return false
	}
	ix := tx.Message.Instructions[0]
	if int(ix.ProgramIDIndex) >= len(tx.Message.AccountKeys) || !tx.Message.AccountKeys[ix.ProgramIDIndex].Equals(solana.SystemProgramID) {
		return false
	}
	return len(ix.Data) >= 4 && binary.LittleEndian.Uint32(ix.Data) == advanceNonceAccount
}
