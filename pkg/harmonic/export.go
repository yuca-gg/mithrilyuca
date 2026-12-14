package harmonic

import (
	"time"

	"google.golang.org/grpc"
)

// AwaitHeaders waits, for at most 10s, for a stream's response headers, which
// is when a subscription counts as live.
func AwaitHeaders(stream grpc.ClientStream) error {
	return awaitHeaders(stream)
}

// JitteredBackoff waits between half of max and max.
func JitteredBackoff(max time.Duration) time.Duration {
	return jitteredBackoff(max)
}
