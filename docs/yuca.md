# MithrilYuca

MithrilYuca is Mithril with a client of the Yuca block builder: while the validator leads, the
builder schedules its block and the validator executes what it sends. It is the Mithril
counterpart of FireYuca (Firedancer with the `yucacl` tile) and AgaveYuca (jito-solana), against
the same builder and protocol (`YucaApi`, `pkg/yuca/proto/upstream/`).

It is built on Overclock's `alpenglow-dev` branch. The code is in `pkg/yuca` (the builder
client), `pkg/jito` (the Jito Block Engine session and the bundle stage) and
`cmd/mithril/yucacmd` (the admin commands); the patches to upstream files are listed under
[Rebasing on upstream](#rebasing-on-upstream).

The gossip client ID is upstream Mithril's: this flavor does not announce one of its own.

## Requirements

The host is a Mithril validator host as the README describes it. The client adds no hardware
requirement, no key but the validator's identity, which signs each builder's challenge, and no
listening port. It runs only with `consensus.mode = "validator"`, and not together with
`[harmonic]`: both would build the leader slots.

A builder builds only once the Jito Block Engine has reported a block builder (see
[What it does](#what-it-does)), so the validator runs with `[jito]` as well. Without it the
client connects to the builders but the validator builds every slot itself.

## First run

Not yet run against a live cluster, builder or Block Engine: start on testnet, in the steps
below, each adding one thing to the one before.

### Build

On Ubuntu 24.04 with `build-essential` and Go 1.27.3 (steps 3 and 4 of the README's Getting
Started; its step 1 clones stock Mithril, use this instead):

```
git clone https://github.com/yuca-gg/mithrilyuca.git
cd mithrilyuca
make build
./mithril yuca --help
```

The default branch, `mithrilyuca`, is this flavor. If `mithril yuca` is an unknown command, the
binary is stock Mithril, which may ignore `[yuca]` and `[jito]` without a word: unknown config
keys are not reported.

### 1. A verifying node

```
./mithril config init
./mithril config set network.cluster testnet
./mithril config set network.rpc '["https://api.testnet.solana.com"]'
./mithril run
```

It votes on nothing, needs no keypair and executes what the cluster produces. Leave `[yuca]` and
`[jito]` out: with `consensus.mode = "verifying"` either one stops the start. So this step tests
the host, the sync and that this build follows the cluster, and none of the Yuca code.

### 2. A validator without stake

`./mithril config init --validator` lays out the keys validator mode needs. Use a new identity,
never one another node is running. Then add the two sections, which `config init` and `setup` do
not write and `mithril doctor` does not check:

```toml
[yuca]
    enabled = true
    builder = "<host:port of the testnet builder>"

[jito]
    enabled = true
    block_engine_url = "https://testnet.block-engine.jito.wtf"
    tip_payment_program = "GJHtFqM9agxPmkeKjHny6qiRKrXZALvvFGiKf11QE7hy"
    tip_distribution_program = "DzvGET57TAgEDxvm3ERUM4GNcsAJdqjDLCne9sdfY4wf"
    merkle_root_upload_authority = "7T4inmPmtNBX3MhLwJ9hFsSMnGJYYkKioVABSNTWVRuS"
```

Before starting it:

- the builder's operator allows the identity and lets the host's IP in;
- the Block Engine accepts the identity;
- the path to the builder is private: the session is plaintext, and nothing proves to the
  validator that it is the builder that answers.

With no stake the node has no leader slots and does not vote. This step tests the sessions: the
log lines and `get-yuca-config` of [Check that it works](#check-that-it-works), up to `active=0`,
and the builder's TPU in gossip.

### 3. A validator with stake

Only leader slots exercise the rest: the builder's batches, the bundle stage, the tip crank and
the shreds to the builder. The identity also pays for the tip crank: transaction fees, and once
an epoch the rent of its tip distribution account. Keep SOL on it: when the crank fails the builder loses the slot.

In the first leader slots look at `Yuca slot <slot>: committed=<n>`, above 0 when the builder
sent something, and for a failed tip crank, not only at `state0=healthy`. Mithril itself skips
its leader slots at an epoch's start and while partitioned epoch rewards are paid; those are not
Yuca's. `mithril yuca disable --ledger <ledger>` gives every slot back to the validator without a
restart.

## Configure

Each key has a flag, `--yuca-<key>` and `--jito-<key>` with `_` as `-`; a flag wins over the
file. A config that fails a check stops the validator at boot with a message naming the key.

### `[yuca]`

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Run the client |
| `builder` | | The primary builder, `host:port`, plaintext gRPC. Required when enabled |
| `secondary_builder` | | A second builder, `host:port`, optional. It builds when the primary does not |
| `num_workers` | `8` | Threads executing batches that do not conflict, 1 to 64. Conflicting batches run in arrival order |
| `bundle_streams` | `1` | `ForwardBundles` streams each builder session opens, 1 to 4 |

A builder address must resolve to a unicast IPv4 address with a nonzero port; a URL with a
scheme (`http://`) is refused. The secondary must be another builder than the primary, by name
(case ignored) and by resolved address: a builder keeps one session per validator identity, so
two names for one builder would have the sessions replace each other. Another port on the same
host is another builder.

### `[jito]`

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Keep a session with a Jito Block Engine |
| `block_engine_url` | | `http://` or `https://` endpoint. Required when enabled |
| `block_engine_tls_domain` | | TLS server name override |
| `tls_cert_verify` | `true` | `false` turns off certificate checks; development only |
| `tip_payment_program` | | Required when enabled |
| `tip_distribution_program` | | Required when enabled |
| `merkle_root_upload_authority` | | Required when enabled |
| `commission_bps` | `0` | Commission on tips, 0 to 10000 |

Jito's mainnet and testnet programs are in `config.example.toml`; they differ, and with the other
cluster's every tip crank fails. `[jito]` also refuses `[harmonic]`, which
runs its own Block Engine session.

### Network

| Direction | Protocol | Peer | What |
|---|---|---|---|
| out | TCP | each builder's `host:port` | The session: one connection per builder, kept at all times while enabled |
| out | UDP | the active builder's shred receivers | The leader shreds of that builder's slots, besides what Turbine sends |
| out | TCP | the Block Engine | The Jito session |

The builder's side lets this validator's IP in on its `YucaApi` port. While a builder is active,
gossip advertises the builder's TPU and TPU forwards as this validator's, so the cluster sends
this validator's transactions to the builder.

## Runtime control

Through the admin RPC socket, `<ledger>/admin.rpc`, on the validator's host. `<ledger>` is the
running node's `storage.shredstore` directory (`--ledger-path`), as for `mithril set-identity`.

```
mithril yuca get-yuca-config --ledger <ledger>
mithril yuca set-yuca-config --ledger <ledger> [--enable|--disable] [--builder 0|1 --url host:port]
mithril yuca enable --ledger <ledger>
mithril yuca disable --ledger <ledger>
```

- `--disable` (or `yuca disable`) closes both sessions and connects none until `--enable`. The
  block and the TPU gossip advertises go back to this validator's own at once, with no grace;
  a leader slot under way is handed back as on a builder loss (below). `--enable` connects both
  again at once.
- `--url` moves a builder to a new address and reconnects its session at once, skipping the
  backoff: `--builder 0` the primary (the default), `--builder 1` the secondary. With one
  builder, `--builder 1` adds the secondary. The same address again reconnects; the other
  builder's address is refused. If the builder moved was the active one, that is a builder loss.
- `set-yuca-config` changes all or nothing and prints what `get-yuca-config` prints. The state
  it shows may not include the change yet: the client applies it within a millisecond.
- A change lasts until the next restart, which reads `[yuca]` again.
- Both fail with `Yuca is not running: the validator started without yuca.enabled` on a
  validator started without `[yuca]`.

The calls are JSON-RPC 2.0 on the socket, as AgaveYuca names them: `getYucaConfig` with no
parameters, and `setYucaConfig` with `[enable, builder, url]`, each nullable.

## Check that it works

`get-yuca-config` prints one `key=value` a line:

```
enabled=true
url0=builder-a.example.com:18200
addr0=203.0.113.10:18200
state0=healthy
standby0=false
url1=builder-b.example.com:18200
addr1=203.0.113.11:18200
state1=healthy
standby1=true
active=0
tpu=203.0.113.10:9007
tpu_forwards=203.0.113.10:9008
bundle_streams=1
```

A session is `disconnected`, `connecting`, `authenticating`, `live` (the builder accepted the
proof) or `healthy` (live, and its config came on this connection). `active` is the index of the
builder that builds, `none` if none does. `tpu` and `tpu_forwards` are the QUIC addresses gossip
advertises: the active builder's, the last one's for 5 s after none is, this validator's own
otherwise.

A start that works logs these lines:

```
Yuca enabled: builders [builder-a.example.com:18200 (203.0.113.10:18200) ...], workers 8, bundle streams 1
Yuca: session with the primary builder 203.0.113.10:18200 live, standby=false
Jito Block Engine <url>: block builder <pubkey>, commission <n>%
Yuca: the Block Engine reported a block builder
Yuca: building with the primary builder builder-a.example.com:18200, TPU 203.0.113.10:9001, from the next leader slot
```

and one line per leader slot a builder owned:
`Yuca slot <slot>: committed=<n> failed=<n> refused=<n> retired=<n> late=<n> parallel=<n>`.

On the metrics endpoint (`[metrics] bind_addr`, `:9090` by default), with a builder active:

| Metric | Healthy |
|---|---|
| `yucacl_state{yucacl_session="primary"}` | 4 (healthy) |
| `yucacl_role{yucacl_session="primary"}` | 1 (active); a builder on standby is 2 |
| `yucacl_healthy`, `yucacl_block_owned` (in its slots) | 1 |
| `yucacl_block_builder_reported`, `jito_block_engine_connected` | 1 |
| `yucacl_tpu_advert` | 1 |
| `yucacl_shred_receivers` | above 0 |
| `yucacl_leader_slot{yucacl_slot_owner="builder"}` | grows by one per leader slot |
| `yucacl_result_sent{yucacl_result="committed"}` | grows: batches ran and their results went back |

## What it does

- One session per builder: connect, `GetAuthChallenge`, the challenge signed by the identity,
  `InitSchedulerStream` opened with the proof. Once the builder's first `BuilderHeartBeat` says
  it took the proof, a `ValidatorHeartBeat` every 5 s, a `Pong` for each `Ping`, a
  `GetBuilderConfig` every 5 s and its `ForwardBundles` streams. The session ends after 6 s
  without a `BuilderHeartBeat`, 5 s without the answer to a call, a refused proof, the builder
  ending the stream, or a result it could not deliver (2048 waiting), and reconnects after a
  randomized backoff: 0.125 to 0.25 s after a session that went live, doubling on each
  failure after it up to 0.5 to 1 s.
- The active builder is the first, primary then secondary, whose session is healthy, whose last
  heartbeat does not say standby and whose config gave a usable TPU; none while the client is
  disabled or the Block Engine has reported no block builder. When both build, the primary does.
- A leader slot is the active builder's if one is active as the slot starts. The builder gets
  the slot's `LeaderState`, and its batches execute in the slot: an atomic batch
  (`revert_on_error`) all or nothing, others transaction by transaction, batches that do not
  conflict in parallel. The TPU stays closed; votes go in as always. Each batch gets one
  `AtomicTxnBatchResult` on the connection it came on. A batch for a slot that has passed is
  answered `OUTSIDE_LEADER_SLOT`; one for the next slot waits for it, up to 800 ms.
- Refused whole, whatever the builder: a batch with a transaction that loads the
  `tip_payment_program`, through an address lookup table or not (`SANITIZE_FAILURE`), so only the
  tip crank moves the tips, and one with a simple vote (`VOTE_TRANSACTION_FAILURE`). The bundle
  stage refuses Block Engine bundles that load the program too.
- Any other slot is this validator's own: the TPU opens and the Block Engine's bundles run in it,
  in arrival order, after the tip crank.
- With `[jito]`, the tip crank lands before the first batch of a builder slot and names the block
  builder the Block Engine reports. Every Block Engine bundle is copied to the active builder on
  its `ForwardBundles` streams, round robin over those with room, never blocking the Block
  Engine stream. Bundles pending when a builder takes the block are dropped; those that come while
  it owns the block are kept and run first when the block comes back to this validator.
- While a builder is active, gossip advertises its TPU, and the leader shreds of its slots also go
  to its shred receivers. A slot or a rest of one that this validator builds does not go there.

## When a builder is down or late

The validator always produces its block; the cases below differ in who fills it.

- No active builder when a leader slot starts: the validator builds the slot.
- The active builder goes away mid-slot (its session closes, it turns standby, its config loses
  the TPU, it is moved or the client disabled by the admin RPC). The rest of the slot is this
  validator's: its batches that have not started never run and are not answered, the ones
  executing finish and are answered, and the TPU opens once they are done
  (`Yuca slot <slot>: builder lost, this validator builds the rest`).
- The tip crank fails, at the slot's start or when the Block Engine reports another block builder
  mid-slot. The rest of the slot is this validator's, and the builder's batches for it are answered
  `OUTSIDE_LEADER_SLOT`. The builder stays active, and the crank is tried again in its next slot
  (`Yuca slot <slot>: tip crank failed, the slot goes back to this validator: <error>`). No Block
  Engine bundle runs in the slot either until the crank lands.
- The other builder replaces it. A builder that becomes active, after a loss or because the one
  before turned standby, builds from the next leader slot; the slot under way stays with this
  validator as above. Each change of the active builder from one to the other counts in
  `yucacl_active_switch`, through a time with none active included.
- The TPU follows after 5 s. Gossip keeps the last active builder's TPU for 5 s with no builder
  active, so a short disconnect does not move it, then goes back to this validator's own
  (`Yuca: no active builder for 5s; advertising this validator's own TPU`,
  `yucacl_tpu_grace_expired`). `yuca disable` skips the grace.
- Both builders say they build: the primary builds (`Yuca: both builders say they build;
  building with the primary`, `yucacl_both_active`, once per episode). Tell the builders'
  operator.
- A builder on standby does not take over by itself: its operator activates it.
- The builder is active but late. A slot it owns holds only what it sent in time, beside the
  votes and the tip crank. Batches that miss the drain deadline at the end of the slot are
  answered `OUTSIDE_LEADER_SLOT` or `POH_TIMEOUT`.
- The Block Engine is down. Until it has reported a block builder no builder is active
  (`yucacl_block_builder_reported` 0); once it has, the last report is kept across its
  reconnects and failed refreshes.

## Moving the identity

`mithril set-identity` moves the client with the identity: both sessions close and prove the new
identity at once, without the backoff. Before a spare is needed, have the builder's operator
allow the staked identity and let the spare's IP through its firewall. The block builder the
Block Engine last reported is kept through the switch, so a builder can be active as soon as its
session with the new identity is healthy.

## Metrics

All are on the Prometheus endpoint. Names and labels follow FireYuca's `yucacl` tile where the
meaning is the same, so one dashboard (`docs/grafana/mithrilyuca.json`) reads both. Counters
carry no `_total` suffix.

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `yucacl_enabled` | gauge | | 1 while the client runs and is not disabled |
| `yucacl_state` | gauge | `yucacl_session`: primary, secondary | 0 disconnected, 1 connecting, 2 authenticating, 3 live, 4 healthy |
| `yucacl_role` | gauge | `yucacl_session` | 0 down, 1 active, 2 standby, 3 idle |
| `yucacl_healthy` | gauge | | 1 while a builder is active |
| `yucacl_healthy_transition` | counter | `yucacl_transition`: up, down | A builder active with none before; none active any more |
| `yucacl_active_switch` | counter | | The active builder became the other one |
| `yucacl_both_active` | counter | | Both builders started saying they build |
| `yucacl_block_owned` | gauge | | 1 while a builder owns the leader slot under way |
| `yucacl_leader_slot` | counter | `yucacl_slot_owner`: builder, local | Leader slots, by who built them from the start |
| `yucacl_tpu_advert` | gauge | | 1 while gossip advertises a builder's TPU |
| `yucacl_tpu_grace_nanos` | gauge | | Time gossip has kept the last builder's TPU with none active |
| `yucacl_tpu_grace_expired` | counter | | Gossip went back to this validator's own TPU after the grace |
| `yucacl_shred_receivers` | gauge | | The active builder's shred receivers |
| `yucacl_connect` | counter | `yucacl_session` | Connections established |
| `yucacl_disconnect` | counter | `yucacl_session` | Connections that ended |
| `yucacl_disconnect_reason` | counter | `yucacl_disconnect`: connect_fail, io, silence, timeout, auth_fail, stream_end, keyswitch, result_dropped, control | Connections that ended, either builder, by why |
| `yucacl_auth` | counter | `yucacl_outcome`: ok, fail | Proofs, by outcome |
| `yucacl_heartbeat_tx`, `yucacl_pong_tx`, `yucacl_config_poll`, `yucacl_result_message` | counter | `yucacl_outcome` | Messages and calls, by outcome |
| `yucacl_heartbeat_rx` | counter | | `BuilderHeartBeat`s received |
| `yucacl_msg_malformed` | counter | | Builder messages with nothing known, or over 8 batches |
| `yucacl_leader_state` | counter | `yucacl_leader_state` | Leader states, by what became of them |
| `yucacl_batch_message_rx` | counter | | Messages of batches |
| `yucacl_batch_rx` | counter | `yucacl_batch_rx`: published, not_active, not_owned, stale, late, no_room, refused, retired, malformed, empty | Batches, by what became of them |
| `yucacl_txn_published` | counter | | Transactions of batches admitted |
| `yucacl_result_sent` | counter | `yucacl_result`: committed, transaction_error, scheduling_error, deserialization, generic | Results sent |
| `yucacl_result_dropped` | counter | `yucacl_result_drop`: stale, queue_full, session_closed | Results never sent |
| `yucacl_slot_max_parallel` | histogram | | Most batches a builder slot ran at once |
| `yucacl_bundle_tile` | gauge | | 1 with `[jito]` |
| `yucacl_block_builder_reported` | gauge | | 1 once the Block Engine reported a block builder |
| `yucacl_bundle_stream_opened`, `_ended`, `yucacl_bundle_sent`, `yucacl_bundle_stream_full` | counter | `yucacl_bundle_stream`: 0 to 3 | `ForwardBundles` streams and the bundles on them |
| `yucacl_bundle_dropped` | counter | `yucacl_bundle_drop`: no_session, queue_full, malformed | Block Engine bundles not forwarded |
| `yucacl_block_engine_bundle` | counter | `yucacl_block_engine_bundle` | Block Engine bundles around a builder's ownership of the block |
| `jito_block_engine_connected` | gauge | | 1 while the Block Engine session is up |
| `jito_block_engine_sessions`, `jito_block_engine_resets` | counter | | Sessions made and redone |
| `jito_block_engine_fee_info` | counter | `outcome` | `GetBlockBuilderFeeInfo` calls |
| `jito_block_builder_reported` | gauge | | 1 once a block builder was reported |
| `jito_block_engine_num_bundles`, `_num_bundle_packets`, `_num_packets` | counter | | What the Block Engine sent |
| `jito_block_engine_packets_dropped` | counter | `reason` | Block Engine packets not given to the TPU |
| `jito_block_engine_num_yuca_tee_dropped` | counter | | Bundles not copied to the Yuca client, its queue full |
| `jito_bundle_stage_bundles` | counter | `outcome` | Bundles in the bundle stage, by what became of them |
| `jito_bundle_stage_queued` | gauge | | Bundles queued |
| `jito_bundle_stage_intake_dropped` | counter | | Messages of bundles dropped, the stage's intake full |
| `jito_bundle_crank_attempted` | counter | `result` | Tip state checks before a slot's first bundle or batch |

## Troubleshooting

| What you see | What it means | What to do |
|---|---|---|
| `state0=disconnected` or `connecting`; `yucacl_disconnect_reason{yucacl_disconnect="connect_fail"}` grows | Nothing answers at the builder's address | Check the address, the builder's firewall and that the builder runs |
| `auth_fail` grows; `refused the scheduler stream` or `ended the scheduler stream` before the session went live | The builder does not accept this identity | Have the builder's operator allow the identity |
| `silence` or `timeout` grow | The builder stopped answering on an open connection | Check the path to the builder; ask its operator |
| `state0=healthy`, `standby0=true`, `active=none` | The builder is on standby | Its operator activates it |
| `state0=healthy`, `standby0=false`, `active=none`; `no block builder from the Block Engine` | The Block Engine has not reported a block builder | Check `[jito]`, `Jito Block Engine` log lines and `jito_block_engine_connected` |
| `tip crank failed` in the log in every leader slot; `jito_bundle_crank_attempted` grows with `creation_failed` or `insertion_failed` | The tip accounts cannot be set for this validator, so it builds the builder's slots | `tip payment program is not initialized`: the programs in `[jito]` are another cluster's. Otherwise check the identity's SOL, that the vote account is this identity's, and `commission_bps` |
| `yucacl_both_active` grows | Both builders build at once | Tell the builders' operator; the primary builds meanwhile |
| `yucacl_batch_rx{yucacl_batch_rx="late"}` grows | Batches arrive after their slot | Ask the builder's operator |
| `result_dropped` `queue_full` and `result_dropped` disconnects | The builder is not reading its stream | The session reconnects by itself; ask the builder's operator |
| `yucacl_bundle_dropped` or `yucacl_bundle_stream_full` grow | Bundles did not reach the builder: no session, 256 waiting, or the builder not reading | More `bundle_streams` help only if the builder allows them |

## Rebasing on upstream

The flavor lives on a branch over Overclock's `alpenglow-dev`. Most of it is in directories
upstream does not have: `pkg/yuca/`, `pkg/jito/`, `cmd/mithril/yucacmd/`,
`cmd/mithril/node/{yuca,jito}{,_test}.go`, `pkg/adminrpc/yuca{,_test}.go`,
`pkg/harmonic/export.go`, `pkg/turbine/extra_receivers_test.go` and this file. The patches to
upstream files are small and each has one job:

| File | Patch |
|---|---|
| `pkg/blockprod/bank.go` | `WorkingBank.BlockCostRemaining`, for the leader state |
| `pkg/blockprod/bank_bundle.go`, `bank_parallel.go` | `BundleResult` carries the failed transaction's error and, per committed transaction, CUs, loaded accounts data size, fee payer balance and success; `BundleInput.Blocked` and `PreparedBundle.Loads`, to refuse the tip payment program |
| `pkg/blockprod/leader_hooks.go` | `LeaderSlotInfo.ParentBlockID` |
| `pkg/turbine/turbine_broadcaster.go` | `SetExtraReceivers`: leader shreds from a given slot on also go to the builder's shred receivers |
| `pkg/harmonic/crank.go`, `crank_test.go` | With no strategy memo, the tip crank is jito-solana's: no memo instruction, a random read-only account on a block builder change |
| `pkg/adminrpc/server.go`, `client.go` | Extra method handlers, and calls that return a result |
| `pkg/config/config.go` | Defaults of `[yuca]` and `[jito]` |
| `cmd/mithril/node/node.go` | Load `[yuca]` and `[jito]`, start them, hand the client to the admin RPC |
| `cmd/mithril/node/admin_rpc.go` | Serve the Yuca calls |
| `cmd/mithril/main.go` | The `yuca` command |
| `config.example.toml` | The `[yuca]` and `[jito]` sections |
| `README.md` | The pointer to this file |

To rebase:

```
git fetch upstream
git rebase upstream/alpenglow-dev
make build
go test -race ./pkg/yuca/... ./pkg/jito ./pkg/adminrpc ./pkg/blockprod ./pkg/turbine ./pkg/harmonic ./cmd/mithril/...
```

Conflicts land in the files above. When upstream changes them, check:

- `blockprod`: `LeaderHooks`, `LeaderSlotInfo`, `DeadlineSlotHolder`, `PrepareBundle`,
  `ExecuteBundle`, `CommitBundle` and `AllowTPU` keep their meaning; the client is written
  against them. `TestBatchRoundTrip` in `pkg/yuca` checks the per-transaction results.
- `turbine`: the extra receivers still get every leader shred from their first slot on
  (`pkg/turbine/extra_receivers_test.go`).
- `harmonic`: `TipCrank`, `TPUAdvertisement`, the Block Engine auth and token code, which
  `pkg/jito` reuses, keep their behaviour.
- `node.go`: Yuca and Jito still start after the TPU and gossip and before the leader loop, and
  the admin RPC still starts after them.
- Replay is untouched: the flavor changes only the leader path, so replay stays byte-identical
  to upstream.
