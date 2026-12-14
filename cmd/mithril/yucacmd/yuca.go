// Package yucacmd implements `mithril yuca`, the client for a running node's
// Yuca builder client through its admin RPC socket.
package yucacmd

import (
	"errors"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/adminrpc"
	"github.com/spf13/cobra"
)

const ledgerHelp = "Ledger directory of the running node (its storage.shredstore)"

// Command returns the yuca command and its subcommands.
func Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "yuca",
		Short: "Show or change the Yuca client of a running validator",
		Long: `Show or change the Yuca builder client of a running validator through
its admin RPC socket, <ledger>/admin.rpc, as AgaveYuca's get-yuca-config and
set-yuca-config do. <ledger> is the running node's storage.shredstore
directory (the --ledger-path flag of mithril run).

Changes apply only to the running process; a restart reads [yuca] again.`,
	}
	cmd.AddCommand(getCommand(), setCommand(), switchCommand("enable", true), switchCommand("disable", false))
	return cmd
}

func getCommand() *cobra.Command {
	var ledger string
	cmd := &cobra.Command{
		Use:          "get-yuca-config --ledger <ledger>",
		Short:        "Show the Yuca client of the running validator",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return call(cmd, ledger, func(c *adminrpc.Client) (adminrpc.YucaInfo, error) { return c.GetYucaConfig() })
		},
	}
	ledgerFlag(cmd, &ledger)
	return cmd
}

func setCommand() *cobra.Command {
	var (
		ledger          string
		enable, disable bool
		builder         int
		url             string
	)
	cmd := &cobra.Command{
		Use:   "set-yuca-config --ledger <ledger> [--enable|--disable] [--builder 0|1 --url host:port]",
		Short: "Change the Yuca client of the running validator",
		Long: `--disable closes both builder sessions and connects none until --enable;
the block and the TPU gossip advertises go back to this validator's own at
once, the leader slot under way included. --enable connects both at once.
--url closes that builder's session and connects to the new address at once,
the same address included; with one builder configured, --builder 1 adds the
secondary. An address that is the other builder's is refused, and a refused
request changes nothing. The change is live only: a restart reads [yuca]
again.`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			flags := cmd.Flags()
			if !enable && !disable && !flags.Changed("url") {
				return errors.New("nothing to change: pass --enable, --disable or --url")
			}
			if flags.Changed("builder") && !flags.Changed("url") {
				return errors.New("--builder needs --url")
			}
			if builder != 0 && builder != 1 {
				return fmt.Errorf("--builder must be 0 (the primary) or 1 (the secondary), not %d", builder)
			}
			var on *bool
			if enable || disable {
				on = &enable
			}
			var index *int
			var address *string
			if flags.Changed("url") {
				index, address = &builder, &url
			}
			return call(cmd, ledger, func(c *adminrpc.Client) (adminrpc.YucaInfo, error) {
				return c.SetYucaConfig(on, index, address)
			})
		},
	}
	ledgerFlag(cmd, &ledger)
	cmd.Flags().BoolVar(&enable, "enable", false, "Run the client: connect to the builders")
	cmd.Flags().BoolVar(&disable, "disable", false, "Hold the client off: no session, the block and the TPU are this validator's own")
	cmd.Flags().IntVar(&builder, "builder", 0, "The builder --url sets: 0 the primary, 1 the secondary")
	cmd.Flags().StringVar(&url, "url", "", "The builder's new address, host:port, plaintext gRPC")
	cmd.MarkFlagsMutuallyExclusive("enable", "disable")
	return cmd
}

// switchCommand is set-yuca-config --enable or --disable.
func switchCommand(name string, on bool) *cobra.Command {
	var ledger string
	short := "Run the Yuca client of the running validator: connect to the builders"
	if !on {
		short = "Hold the Yuca client of the running validator off: the block and the TPU are its own"
	}
	cmd := &cobra.Command{
		Use:          name + " --ledger <ledger>",
		Short:        short,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return call(cmd, ledger, func(c *adminrpc.Client) (adminrpc.YucaInfo, error) { return c.SetYucaConfig(&on, nil, nil) })
		},
	}
	ledgerFlag(cmd, &ledger)
	return cmd
}

func ledgerFlag(cmd *cobra.Command, ledger *string) {
	cmd.Flags().StringVar(ledger, "ledger", "", ledgerHelp)
	_ = cmd.MarkFlagRequired("ledger")
}

// call runs fn against the node and prints what it answers, one key=value a
// line.
func call(cmd *cobra.Command, ledger string, fn func(*adminrpc.Client) (adminrpc.YucaInfo, error)) error {
	client, err := adminrpc.Dial(ledger)
	if err != nil {
		return err
	}
	defer client.Close()
	info, err := fn(client)
	if err != nil {
		return fmt.Errorf("%s: %w", cmd.Name(), err)
	}
	fmt.Fprint(cmd.OutOrStdout(), info)
	return nil
}
