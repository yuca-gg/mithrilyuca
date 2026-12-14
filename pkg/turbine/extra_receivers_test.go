package turbine

import (
	"net"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTurbineBroadcasterSendsToExtraReceiversWhileSet(t *testing.T) {
	root, extra := listenUDP(t), listenUDP(t)
	leaderPub, leaderKey := testIdentity(t)
	rootPub, _ := testIdentity(t)
	b, err := NewTurbineBroadcaster(TurbineBroadcasterConfig{
		Self:  func() solana.PublicKey { return leaderPub },
		Peers: &mutableTVUPeers{peers: []gossip.TVUPeer{{Pubkey: gossip.Pubkey(rootPub), TVUAddr: root.LocalAddr().(*net.UDPAddr)}}},
		Stakes: func(uint64) map[solana.PublicKey]uint64 {
			return map[solana.PublicKey]uint64{leaderPub: 1, rootPub: 1}
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })

	gen := ShredGenerator{Slot: 90, ParentSlot: 89, Version: 44, ReferenceTick: 63}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), []byte("leader block"), true, solana.Hash{9}, 0, 0)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(packets), 2)

	receivers := []*net.UDPAddr{extra.LocalAddr().(*net.UDPAddr)}
	b.SetExtraReceivers(receivers, 90)
	require.NoError(t, b.Broadcast(packets[:1]))
	assert.Equal(t, packets[0], readPacket(t, root))
	assert.Equal(t, packets[0], readPacket(t, extra))

	for name, set := range map[string]func(){
		"cleared":      func() { b.SetExtraReceivers(nil, 0) },
		"a later slot": func() { b.SetExtraReceivers(receivers, 91) },
	} {
		set()
		require.NoError(t, b.Broadcast(packets[1:2]))
		assert.Equal(t, packets[1], readPacket(t, root))
		require.NoError(t, extra.SetReadDeadline(time.Now().Add(100*time.Millisecond)))
		_, _, err = extra.ReadFromUDP(make([]byte, packetDataSize))
		assert.Error(t, err, "%s: the receivers get nothing", name)
	}
}
