package yuca

import (
	"errors"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// screamingSnake turns AccountInUse into ACCOUNT_IN_USE.
func screamingSnake(name string) string {
	var b strings.Builder
	for i, r := range name {
		if i > 0 && unicode.IsUpper(r) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}

// The executor passes replay's transaction error through as the wire reason,
// so the two enums must number the same errors the same way.
func TestTransactionErrorNumberingMatchesTheWire(t *testing.T) {
	for e := replay.TransactionErrorType(0); e <= replay.TransactionErrorProgramCacheHitMaxLimit; e++ {
		assert.Equal(t, screamingSnake(e.String()), typespb.TransactionErrorReason(e).String(), "replay error %d", e)
	}
}

func TestBuilderTPUValidation(t *testing.T) {
	sock := func(ip string, port uint32) *typespb.Socket { return &typespb.Socket{Ip: ip, Port: port} }
	good := sock("10.0.0.1", 8000)
	for name, tc := range map[string]struct {
		tpu, fwd *typespb.Socket
		ok       bool
	}{
		"usable":         {good, sock("10.0.0.1", 8001), true},
		"top port":       {sock("10.0.0.1", 65529), good, true},
		"no QUIC room":   {sock("10.0.0.1", 65530), good, false},
		"port 0":         {sock("10.0.0.1", 0), good, false},
		"unspecified":    {sock("0.0.0.0", 8000), good, false},
		"multicast":      {sock("224.0.0.1", 8000), good, false},
		"broadcast":      {sock("255.255.255.255", 8000), good, false},
		"ipv6":           {sock("::1", 8000), good, false},
		"not an address": {sock("builder", 8000), good, false},
		"no forwards":    {good, nil, false},
		"no tpu":         {nil, good, false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, ok := builderTPU(&typespb.YucaConfig{TpuSock: tc.tpu, TpuFwdSock: tc.fwd})
			assert.Equal(t, tc.ok, ok)
			if ok {
				assert.Equal(t, tc.tpu.GetPort()+6, uint32(cfg.Sockets().QUIC.Port))
			}
		})
	}
}

func TestShredReceiversDedupAndBound(t *testing.T) {
	cfg := &typespb.YucaConfig{}
	for i := range 40 {
		cfg.ShredSocks = append(cfg.ShredSocks, &typespb.Socket{Ip: "10.0.0.1", Port: uint32(9000 + i)})
	}
	cfg.ShredSocks = append([]*typespb.Socket{
		{Ip: "10.0.0.1", Port: 9000},
		{Ip: "0.0.0.0", Port: 1},
		{Ip: "10.0.0.2", Port: 65535},
	}, cfg.ShredSocks...)
	got := shredReceivers(cfg)
	require.Len(t, got, maxShredReceivers)
	assert.Equal(t, "10.0.0.1:9000", got[0].String())
	assert.Equal(t, "10.0.0.2:65535", got[1].String())
	assert.Equal(t, "10.0.0.1:9001", got[2].String())
	assert.Empty(t, shredReceivers(&typespb.YucaConfig{}))
}

func packet(data []byte, revert bool) *typespb.Packet {
	return &typespb.Packet{Data: data, Meta: &typespb.Meta{Flags: &typespb.PacketFlags{RevertOnError: revert}}}
}

func TestParseBatches(t *testing.T) {
	tx := func(seq uint64) []byte { return txfixture.MustSignedTransferWire(seq) }
	badSig := tx(9)
	badSig[1] ^= 0xff
	v1 := txfixture.MustSignedV1Wire(1, 16)
	batches := []*typespb.AtomicTxnBatch{
		{SeqId: 1, MaxScheduleSlot: 50, Packets: []*typespb.Packet{packet(tx(1), true), packet(tx(2), true)}},
		{SeqId: 2, Packets: nil},
		{SeqId: 3, Packets: []*typespb.Packet{packet(tx(1), true), packet(tx(2), true), packet(tx(3), true), packet(tx(4), true), packet(tx(5), true), packet(tx(6), true)}},
		{SeqId: 4, Packets: []*typespb.Packet{packet(tx(1), true), packet(tx(2), false)}},
		{SeqId: 5, Packets: []*typespb.Packet{packet(tx(1), false), packet(tx(2), false)}},
		{SeqId: 6, Packets: []*typespb.Packet{packet(tx(1), true), packet([]byte{1, 2, 3}, true)}},
		{SeqId: 7, Packets: []*typespb.Packet{packet(tx(1), true), packet(badSig, true)}},
		{SeqId: 8, Packets: []*typespb.Packet{packet(v1, false)}},
		{SeqId: 9, Packets: []*typespb.Packet{packet(tx(1), false)}},
		{SeqId: 10, Packets: []*typespb.Packet{packet(make([]byte, 1233), false)}},
	}
	arrival := time.Now()
	got := parseBatches(&typespb.MultipleAtomicTxnBatch{Batches: batches}, &txverify.BatchVerifier{}, func() bool { return false }, 3, arrival)
	require.Len(t, got, len(batches))
	des := func(index uint32, reason typespb.DeserializationErrorReason) *typespb.NotCommitted {
		return deserializationError(index, reason)
	}
	want := []*typespb.NotCommitted{
		nil,
		des(0, typespb.DeserializationErrorReason_EMPTY),
		des(0, typespb.DeserializationErrorReason_SANITIZE_ERROR),
		des(0, typespb.DeserializationErrorReason_INCONSISTENT_BUNDLE),
		des(0, typespb.DeserializationErrorReason_INCONSISTENT_BUNDLE),
		des(1, typespb.DeserializationErrorReason_SANITIZE_ERROR),
		des(1, typespb.DeserializationErrorReason_SANITIZE_ERROR),
		des(0, typespb.DeserializationErrorReason_SANITIZE_ERROR),
		nil,
		des(0, typespb.DeserializationErrorReason_SANITIZE_ERROR),
	}
	for i, b := range got {
		assert.Equal(t, batches[i].GetSeqId(), b.seqID)
		assert.Equal(t, uint64(3), b.conn)
		assert.Equal(t, arrival, b.arrival)
		if want[i] == nil {
			assert.Nil(t, b.refused, "batch %d", b.seqID)
			assert.Len(t, b.txs, len(batches[i].GetPackets()))
			continue
		}
		assert.Equal(t, want[i].String(), b.refused.String(), "batch %d", b.seqID)
		assert.Nil(t, b.txs)
	}
	assert.True(t, got[0].revert)
	assert.Equal(t, uint64(50), got[0].maxScheduleSlot)
	assert.False(t, got[8].revert)

	// v1 parses once it is on.
	got = parseBatches(&typespb.MultipleAtomicTxnBatch{Batches: batches[7:8]}, &txverify.BatchVerifier{}, func() bool { return true }, 3, arrival)
	assert.Nil(t, got[0].refused)
}

// signed is a wire transaction of instructions, signed by its fee payer from
// and any other signer.
func signed(t *testing.T, version solana.MessageVersion, instructions []solana.Instruction, from solana.PrivateKey, others ...solana.PrivateKey) []byte {
	t.Helper()
	tx, err := solana.NewTransaction(instructions, txfixture.TestBlockhash(), solana.TransactionPayer(from.PublicKey()))
	require.NoError(t, err)
	_, err = tx.Message.SetVersion(version)
	require.NoError(t, err)
	_, err = tx.Sign(func(key solana.PublicKey) *solana.PrivateKey {
		for _, k := range append(others, from) {
			if k.PublicKey() == key {
				return &k
			}
		}
		return nil
	})
	require.NoError(t, err)
	wire, err := tx.MarshalBinary()
	require.NoError(t, err)
	return wire
}

// newKeys returns n fresh keys.
func newKeys(t *testing.T, n int) []solana.PrivateKey {
	t.Helper()
	keys := make([]solana.PrivateKey, n)
	for i := range keys {
		key, err := solana.NewRandomPrivateKey()
		require.NoError(t, err)
		keys[i] = key
	}
	return keys
}

func parseOne(packets []*typespb.Packet) *batch {
	msg := &typespb.MultipleAtomicTxnBatch{Batches: []*typespb.AtomicTxnBatch{{SeqId: 1, Packets: packets}}}
	return parseBatches(msg, &txverify.BatchVerifier{}, nil, 3, time.Now())[0]
}

// A simple vote is Agave's: a legacy transaction of one vote instruction with
// one or two signatures. Any other use of the vote program is let in.
func TestParseBatchesRefusesSimpleVotes(t *testing.T) {
	keys := newKeys(t, 4)
	from, second, third, account := keys[0], keys[1], keys[2], keys[3].PublicKey()
	vote := func(signers ...solana.PrivateKey) solana.Instruction {
		metas := solana.AccountMetaSlice{solana.NewAccountMeta(account, true, false)}
		for _, s := range signers {
			metas = append(metas, solana.NewAccountMeta(s.PublicKey(), false, true))
		}
		return solana.NewInstruction(solana.VoteProgramID, metas, []byte{1, 2, 3})
	}
	legacy := solana.MessageVersionLegacy
	one := []solana.Instruction{vote(from)}
	plain := txfixture.MustSignedTransferWire(1)
	for name, tc := range map[string]struct {
		packets []*typespb.Packet
		// index is the refused transaction's, or -1.
		index int
	}{
		"one signature":    {[]*typespb.Packet{packet(signed(t, legacy, one, from), false)}, 0},
		"two signatures":   {[]*typespb.Packet{packet(signed(t, legacy, []solana.Instruction{vote(from, second)}, from, second), false)}, 0},
		"last of a batch":  {[]*typespb.Packet{packet(plain, true), packet(signed(t, legacy, one, from), true)}, 1},
		"three signatures": {[]*typespb.Packet{packet(signed(t, legacy, []solana.Instruction{vote(from, second, third)}, from, second, third), false)}, -1},
		"two instructions": {[]*typespb.Packet{packet(signed(t, legacy, []solana.Instruction{vote(from), vote(from)}, from), false)}, -1},
		"v0":               {[]*typespb.Packet{packet(signed(t, solana.MessageVersionV0, one, from), false)}, -1},
		"not a vote":       {[]*typespb.Packet{packet(plain, false)}, -1},
	} {
		t.Run(name, func(t *testing.T) {
			b := parseOne(tc.packets)
			if tc.index < 0 {
				assert.Nil(t, b.refused)
				assert.Len(t, b.txs, len(tc.packets))
				return
			}
			want := deserializationError(uint32(tc.index), typespb.DeserializationErrorReason_VOTE_TRANSACTION_FAILURE)
			assert.Equal(t, want.String(), b.refused.String())
			assert.Nil(t, b.txs)
		})
	}
}

func TestBundleFailureReasons(t *testing.T) {
	txErr := func(reason typespb.TransactionErrorReason, index uint32) string {
		return transactionError(index, reason).String()
	}
	for name, tc := range map[string]struct {
		in   blockprod.BundleResult
		want string
	}{
		"no leader":   {blockprod.BundleResult{Result: blockprod.ForgeDroppedNoLeader, Index: -1}, schedulingError(typespb.SchedulingError_POH_TIMEOUT).String()},
		"lookup":      {blockprod.BundleResult{Result: blockprod.ForgeDroppedLookup, Index: 2}, deserializationError(2, typespb.DeserializationErrorReason_SANITIZE_ERROR).String()},
		"locks":       {blockprod.BundleResult{Result: blockprod.ForgeDroppedAccountLocks, Index: 1}, txErr(typespb.TransactionErrorReason_TOO_MANY_ACCOUNT_LOCKS, 1)},
		"processed":   {blockprod.BundleResult{Result: blockprod.ForgeDroppedAlreadyProcessed, Index: 0}, txErr(typespb.TransactionErrorReason_ALREADY_PROCESSED, 0)},
		"block cost":  {blockprod.BundleResult{Result: blockprod.ForgeDroppedCost, Reason: costmodel.ExceedBlockCost, Index: -1}, txErr(typespb.TransactionErrorReason_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT, 0)},
		"account":     {blockprod.BundleResult{Result: blockprod.ForgeDroppedCost, Reason: costmodel.ExceedWritableAccountCost, Index: -1}, txErr(typespb.TransactionErrorReason_WOULD_EXCEED_MAX_ACCOUNT_COST_LIMIT, 0)},
		"execution":   {blockprod.BundleResult{Result: blockprod.ForgeDroppedExecution, Index: 1, TxErr: &replay.TransactionError{ErrorType: replay.TransactionErrorInstructionError}}, txErr(typespb.TransactionErrorReason_INSTRUCTION_ERROR, 1)},
		"fee":         {blockprod.BundleResult{Result: blockprod.ForgeDroppedExecution, Index: 0, Err: fees.ErrInsufficientFundsForFee}, txErr(typespb.TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE, 0)},
		"payer":       {blockprod.BundleResult{Result: blockprod.ForgeDroppedExecution, Index: 0, Err: fees.ErrFeePayerNotFound}, txErr(typespb.TransactionErrorReason_ACCOUNT_NOT_FOUND, 0)},
		"other error": {blockprod.BundleResult{Result: blockprod.ForgeDroppedExecution, Index: -1, Err: errors.New("boom")}, genericInvalid("dropped_execution: boom").String()},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, bundleFailure(tc.in).String())
		})
	}
}

func TestCommittedResultFields(t *testing.T) {
	r := committedResult(7, []blockprod.TransactionOutcome{
		{ComputeUnits: 150, LoadedAccountsDataSize: 1000, FeePayerLamports: 5, Succeeded: true},
		{ComputeUnits: 1 << 40, Succeeded: false},
	})
	assert.Equal(t, uint32(7), r.GetSeqId())
	got := r.GetCommitted().GetTransactionResults()
	require.Len(t, got, 2)
	assert.Equal(t, uint32(150), got[0].GetCusConsumed())
	assert.Equal(t, uint32(1000), got[0].GetLoadedAccountsDataSize())
	assert.Equal(t, uint64(5), got[0].GetFeepayerBalanceLamports())
	assert.True(t, got[0].GetExecutionSuccess())
	assert.Equal(t, ^uint32(0), got[1].GetCusConsumed())
	assert.False(t, got[1].GetExecutionSuccess())
}
