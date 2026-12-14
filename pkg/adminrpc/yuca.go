package adminrpc

import (
	"encoding/json"
	"fmt"
	"strings"
)

// YucaBuilderInfo is one builder of the Yuca client, as getYucaConfig and
// setYucaConfig answer it.
type YucaBuilderInfo struct {
	// URL is the address as the operator gave it.
	URL string `json:"url"`
	// Addr is the address resolved, IPv4.
	Addr string `json:"addr"`
	// State is disconnected, connecting, authenticating, live (the builder
	// took the proof) or healthy (live, and its config came on this
	// connection).
	State string `json:"state"`
	// Standby: its last heartbeat said standby.
	Standby bool `json:"standby"`
}

// YucaInfo is what getYucaConfig and setYucaConfig answer, with the field
// names of AgaveYuca's YucaInfo.
type YucaInfo struct {
	Enabled bool `json:"enabled"`
	// Builders are the primary, then the secondary if there is one.
	Builders []YucaBuilderInfo `json:"builders"`
	// Active is the index of the builder building, or nil.
	Active *int `json:"active"`
	// TPU and TPUForwards are the QUIC sockets gossip advertises: the active
	// builder's, or this validator's own. Nil if unknown.
	TPU           *string `json:"tpu"`
	TPUForwards   *string `json:"tpu_forwards"`
	BundleStreams int     `json:"bundle_streams"`
}

// String is one key=value a line, as AgaveYuca's get-yuca-config prints it.
func (i YucaInfo) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "enabled=%t\n", i.Enabled)
	for n, builder := range i.Builders {
		fmt.Fprintf(&b, "url%d=%s\naddr%d=%s\nstate%d=%s\nstandby%d=%t\n",
			n, builder.URL, n, builder.Addr, n, builder.State, n, builder.Standby)
	}
	if i.Active != nil {
		fmt.Fprintf(&b, "active=%d\n", *i.Active)
	} else {
		b.WriteString("active=none\n")
	}
	orUnknown := func(addr *string) string {
		if addr == nil {
			return "unknown"
		}
		return *addr
	}
	fmt.Fprintf(&b, "tpu=%s\ntpu_forwards=%s\nbundle_streams=%d\n", orUnknown(i.TPU), orUnknown(i.TPUForwards), i.BundleStreams)
	return b.String()
}

// YucaService changes and reports a running Yuca client.
type YucaService interface {
	YucaConfig() YucaInfo
	// SetYucaConfig applies the whole change or none of it: enable, if set,
	// and, if url is not empty, builder's address (0 the primary, 1 the
	// secondary; 1 with one builder adds the secondary).
	SetYucaConfig(enable *bool, builder int, url string) (YucaInfo, error)
}

// YucaHandler serves getYucaConfig and setYucaConfig. A nil Service is a
// node that runs no Yuca client.
type YucaHandler struct {
	Service YucaService
}

func (h YucaHandler) Handle(method string, params json.RawMessage) (any, bool, error) {
	switch method {
	case "getYucaConfig", "setYucaConfig":
	default:
		return nil, false, nil
	}
	if h.Service == nil {
		return nil, true, invalidParams("Yuca is not running: the validator started without yuca.enabled")
	}
	if method == "getYucaConfig" {
		return h.Service.YucaConfig(), true, nil
	}
	enable, builder, url, err := decodeSetYucaConfigParams(params)
	if err != nil {
		return nil, true, err
	}
	switch {
	case enable == nil && url == nil:
		return nil, true, invalidParams("nothing to change")
	case builder != nil && url == nil:
		return nil, true, invalidParams("a builder needs its url")
	}
	index, address := 0, ""
	if builder != nil {
		index = *builder
	}
	if url != nil {
		address = *url
		if address == "" {
			return nil, true, invalidParams("the url is empty")
		}
	}
	info, err := h.Service.SetYucaConfig(enable, index, address)
	if err != nil {
		return nil, true, invalidParams("%v", err)
	}
	return info, true, nil
}

// decodeSetYucaConfigParams decodes AgaveYuca's positional parameters
// [enable, builder, url], each nullable; missing trailing ones are null.
func decodeSetYucaConfigParams(params json.RawMessage) (enable *bool, builder *int, url *string, err error) {
	var positional []json.RawMessage
	if len(params) > 0 {
		if err := json.Unmarshal(params, &positional); err != nil || len(positional) > 3 {
			return nil, nil, nil, invalidParams("Invalid params: expected [enable, builder, url]")
		}
	}
	targets := []any{&enable, &builder, &url}
	names := []string{"enable must be a boolean", "builder must be 0 or 1", "url must be a string"}
	for i, raw := range positional {
		if err := json.Unmarshal(raw, targets[i]); err != nil {
			return nil, nil, nil, invalidParams("Invalid params: %s", names[i])
		}
	}
	if builder != nil && *builder != 0 && *builder != 1 {
		return nil, nil, nil, invalidParams("Invalid params: builder must be 0 or 1")
	}
	return enable, builder, url, nil
}

// GetYucaConfig reports the node's Yuca client.
func (c *Client) GetYucaConfig() (YucaInfo, error) {
	var info YucaInfo
	err := c.call("getYucaConfig", []any{}, &info)
	return info, err
}

// SetYucaConfig changes the node's Yuca client: enable, if set, and
// builder's address, if url is set (builder nil is the primary).
func (c *Client) SetYucaConfig(enable *bool, builder *int, url *string) (YucaInfo, error) {
	var info YucaInfo
	err := c.call("setYucaConfig", []any{enable, builder, url}, &info)
	return info, err
}
