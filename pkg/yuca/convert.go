package yuca

import (
	"errors"
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	"github.com/Overclock-Validator/mithril/pkg/jito"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	typespb "github.com/Overclock-Validator/mithril/pkg/yuca/proto/types"
	"github.com/gagliardetto/solana-go"
)

const (
	// maxBatchTransactions is the most packets an atomic batch carries.
	maxBatchTransactions = 5
	// maxBatchesPerMessage: a message with more batches is dropped whole.
	maxBatchesPerMessage = 8
	// tpuPortMax keeps room for the QUIC port, 6 above the advertised one.
	tpuPortMax = 65535 - 6
	// maxShredReceivers bounds the builder's shred receivers.
	maxShredReceivers = 32
)

// batch is a builder batch as the executor takes it: parsed and verified, or
// refused with the answer it gets.
type batch struct {
	seqID           uint32
	maxScheduleSlot uint64
	revert          bool
	txs             []*solana.Transaction
	// refused, if set, is the batch's answer: it never runs.
	refused *typespb.NotCommitted
	// conn is the connection the batch came on, the only one its result may
	// go back on.
	conn    uint64
	arrival time.Time
}

// parseBatches checks, parses and verifies the batches of one message, as the
// BAM receive path does: an empty batch, one over five packets, one mixing
// revert_on_error or not revert-protected with several packets, and one with
// a packet that does not parse or verify are refused with a deserialization
// error, as is one with a simple vote. Signatures are verified together.
func parseBatches(msg *typespb.MultipleAtomicTxnBatch, verifier *txverify.BatchVerifier, txV1Enabled sigverify.TxV1Enabled, conn uint64, arrival time.Time) []*batch {
	out := make([]*batch, 0, len(msg.GetBatches()))
	var verify []*solana.Transaction
	type at struct{ batch, tx int }
	var verifyAt []at
	for _, wire := range msg.GetBatches() {
		b := &batch{seqID: wire.GetSeqId(), maxScheduleSlot: wire.GetMaxScheduleSlot(), conn: conn, arrival: arrival}
		out = append(out, b)
		packets := wire.GetPackets()
		switch {
		case len(packets) == 0:
			b.refused = deserializationError(0, typespb.DeserializationErrorReason_EMPTY)
			continue
		case len(packets) > maxBatchTransactions:
			b.refused = deserializationError(0, typespb.DeserializationErrorReason_SANITIZE_ERROR)
			continue
		}
		b.revert = packets[0].GetMeta().GetFlags().GetRevertOnError()
		consistent := b.revert || len(packets) == 1
		for _, p := range packets[1:] {
			consistent = consistent && p.GetMeta().GetFlags().GetRevertOnError() == b.revert
		}
		if !consistent {
			b.refused = deserializationError(0, typespb.DeserializationErrorReason_INCONSISTENT_BUNDLE)
			continue
		}
		b.txs = make([]*solana.Transaction, len(packets))
		for i, p := range packets {
			tx, ok := jito.ParsePacket(p.GetData(), txV1Enabled)
			if !ok {
				b.refused = deserializationError(uint32(i), typespb.DeserializationErrorReason_SANITIZE_ERROR)
				b.txs = nil
				break
			}
			b.txs[i] = tx
		}
		for i, tx := range b.txs {
			verify = append(verify, tx)
			verifyAt = append(verifyAt, at{len(out) - 1, i})
		}
	}
	errs := make([]error, len(verify))
	verifier.Verify(verify, errs)
	for k, err := range errs {
		if b := out[verifyAt[k].batch]; err != nil && b.refused == nil {
			b.refused = deserializationError(uint32(verifyAt[k].tx), typespb.DeserializationErrorReason_SANITIZE_ERROR)
			b.txs = nil
		}
	}
	for _, b := range out {
		for i, tx := range b.txs {
			if isSimpleVote(tx) {
				b.refused = deserializationError(uint32(i), typespb.DeserializationErrorReason_VOTE_TRANSACTION_FAILURE)
				b.txs = nil
				break
			}
		}
	}
	return out
}

// isSimpleVote is Agave's test for a vote: a legacy transaction of one or two
// signatures whose only instruction is the vote program's.
func isSimpleVote(tx *solana.Transaction) bool {
	return tx.Message.GetVersion() == solana.MessageVersionLegacy && len(tx.Signatures) <= 2 &&
		len(tx.Message.Instructions) == 1 && tx.IsVote()
}

func notCommittedResult(seqID uint32, reason *typespb.NotCommitted) *typespb.AtomicTxnBatchResult {
	return &typespb.AtomicTxnBatchResult{SeqId: seqID, Result: &typespb.AtomicTxnBatchResult_NotCommitted{NotCommitted: reason}}
}

// committedResult reports a landed batch, one entry per transaction.
func committedResult(seqID uint32, outcomes []blockprod.TransactionOutcome) *typespb.AtomicTxnBatchResult {
	results := make([]*typespb.TransactionCommittedResult, len(outcomes))
	for i, o := range outcomes {
		results[i] = &typespb.TransactionCommittedResult{
			CusConsumed:             uint32(min(o.ComputeUnits, uint64(^uint32(0)))),
			FeepayerBalanceLamports: o.FeePayerLamports,
			LoadedAccountsDataSize:  o.LoadedAccountsDataSize,
			ExecutionSuccess:        o.Succeeded,
		}
	}
	return &typespb.AtomicTxnBatchResult{
		SeqId:  seqID,
		Result: &typespb.AtomicTxnBatchResult_Committed{Committed: &typespb.Committed{TransactionResults: results}},
	}
}

func schedulingError(err typespb.SchedulingError) *typespb.NotCommitted {
	return &typespb.NotCommitted{Reason: &typespb.NotCommitted_SchedulingError{SchedulingError: err}}
}

func deserializationError(index uint32, reason typespb.DeserializationErrorReason) *typespb.NotCommitted {
	return &typespb.NotCommitted{Reason: &typespb.NotCommitted_DeserializationError{
		DeserializationError: &typespb.DeserializationError{Index: index, Reason: reason},
	}}
}

func transactionError(index uint32, reason typespb.TransactionErrorReason) *typespb.NotCommitted {
	return &typespb.NotCommitted{Reason: &typespb.NotCommitted_TransactionError{
		TransactionError: &typespb.TransactionError{Index: index, Reason: reason},
	}}
}

func genericInvalid(message string) *typespb.NotCommitted {
	return &typespb.NotCommitted{Reason: &typespb.NotCommitted_GenericInvalid{GenericInvalid: &typespb.GenericInvalid{Message: message}}}
}

// bundleFailure is the answer for a batch the bank refused. The reasons
// follow the BAM path: what fails to resolve is a sanitize error, a slot that
// ended under a batch is a PoH timeout, and an execution error keeps its
// transaction error, whose numbering replay shares with the wire enum.
func bundleFailure(r blockprod.BundleResult) *typespb.NotCommitted {
	index := uint32(max(r.Index, 0))
	switch r.Result {
	case blockprod.ForgeDroppedNoLeader:
		return schedulingError(typespb.SchedulingError_POH_TIMEOUT)
	case blockprod.ForgeDroppedParse, blockprod.ForgeDroppedLookup, blockprod.ForgeDroppedVote:
		return deserializationError(index, typespb.DeserializationErrorReason_SANITIZE_ERROR)
	case blockprod.ForgeDroppedAccountLocks:
		return transactionError(index, typespb.TransactionErrorReason_TOO_MANY_ACCOUNT_LOCKS)
	case blockprod.ForgeDroppedAlreadyProcessed:
		return transactionError(index, typespb.TransactionErrorReason_ALREADY_PROCESSED)
	case blockprod.ForgeDroppedCost:
		return transactionError(index, costReason(r.Reason))
	case blockprod.ForgeDroppedExecution:
		if r.TxErr != nil && r.TxErr.ErrorType <= replay.TransactionErrorProgramCacheHitMaxLimit {
			return transactionError(index, typespb.TransactionErrorReason(r.TxErr.ErrorType))
		}
		if reason, ok := feePayerReason(r.Err); ok {
			return transactionError(index, reason)
		}
	}
	message := r.Result.String()
	if r.Err != nil {
		message += ": " + r.Err.Error()
	}
	return genericInvalid(message)
}

func costReason(reason costmodel.ExceedReason) typespb.TransactionErrorReason {
	switch reason {
	case costmodel.ExceedWritableAccountCost:
		return typespb.TransactionErrorReason_WOULD_EXCEED_MAX_ACCOUNT_COST_LIMIT
	case costmodel.ExceedAllocatedDataSize:
		return typespb.TransactionErrorReason_WOULD_EXCEED_ACCOUNT_DATA_BLOCK_LIMIT
	default:
		return typespb.TransactionErrorReason_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT
	}
}

// feePayerReason classifies a fee payer check that failed before execution.
func feePayerReason(err error) (typespb.TransactionErrorReason, bool) {
	switch {
	case errors.Is(err, fees.ErrInsufficientFundsForFee):
		return typespb.TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_FEE, true
	case errors.Is(err, fees.ErrFeePayerNotFound):
		return typespb.TransactionErrorReason_ACCOUNT_NOT_FOUND, true
	case errors.Is(err, fees.ErrInvalidAccountForFee):
		return typespb.TransactionErrorReason_INVALID_ACCOUNT_FOR_FEE, true
	case errors.Is(err, fees.ErrInsufficientFundsForRent):
		return typespb.TransactionErrorReason_INSUFFICIENT_FUNDS_FOR_RENT, true
	}
	return 0, false
}

// builderTPU is the builder's TPU and TPU forwards, or false if either is
// missing or unusable.
func builderTPU(cfg *typespb.YucaConfig) (harmonic.TPUConfig, bool) {
	tpu, ok := socketAddr(cfg.GetTpuSock(), tpuPortMax)
	if !ok {
		return harmonic.TPUConfig{}, false
	}
	forward, ok := socketAddr(cfg.GetTpuFwdSock(), tpuPortMax)
	if !ok {
		return harmonic.TPUConfig{}, false
	}
	return harmonic.TPUConfig{TPU: tpu, TPUForward: forward}, true
}

// shredReceivers is the builder's usable shred receivers, without
// duplicates, at most maxShredReceivers.
func shredReceivers(cfg *typespb.YucaConfig) []*net.UDPAddr {
	var addrs []netip.AddrPort
	for _, s := range cfg.GetShredSocks() {
		addr, ok := socketAddr(s, 65535)
		if !ok || slices.Contains(addrs, addr) {
			continue
		}
		if len(addrs) == maxShredReceivers {
			break
		}
		addrs = append(addrs, addr)
	}
	out := make([]*net.UDPAddr, len(addrs))
	for i, addr := range addrs {
		out[i] = net.UDPAddrFromAddrPort(addr)
	}
	return out
}

// socketAddr is a unicast IPv4 address other than 0.0.0.0, on a port in
// 1..portMax.
func socketAddr(s *typespb.Socket, portMax uint32) (netip.AddrPort, bool) {
	if s == nil || s.GetPort() == 0 || s.GetPort() > portMax {
		return netip.AddrPort{}, false
	}
	ip, err := netip.ParseAddr(s.GetIp())
	if err != nil || !ip.Is4() || ip.IsUnspecified() || ip.IsMulticast() || ip == netip.AddrFrom4([4]byte{255, 255, 255, 255}) {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(ip, uint16(s.GetPort())), true
}
