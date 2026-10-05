package nxotel

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

type fakeRPCError struct{ code int }

func (e fakeRPCError) Error() string { return fmt.Sprintf("rpc error [%d]", e.code) }
func (e fakeRPCError) Code() int     { return e.code }

type fakeNetError struct{}

func (fakeNetError) Error() string   { return "connection refused" }
func (fakeNetError) Timeout() bool   { return false }
func (fakeNetError) Temporary() bool { return false }

func TestErrorTypeFromCode(t *testing.T) {
	errStr := map[int]string{-32000: "Timeout", -32007: "Connection is closed"}

	cases := []struct {
		name string
		err  error
		want string
	}{
		{"rpc mapped", fakeRPCError{-32000}, "Timeout"},
		{"rpc unmapped", fakeRPCError{-20999}, "rpc_error_-20999"},
		{"context deadline", context.DeadlineExceeded, "timeout"},
		{"context canceled", context.Canceled, "cancelled"},
		{"net error", fakeNetError{}, "transport"},
		{"wrapped net error", fmt.Errorf("dial: %w", fakeNetError{}), "transport"},
		{"plain error", errors.New("something else"), "unknown"},
	}
	for _, tc := range cases {
		if got := ErrorTypeFromCode(tc.err, errStr, "unknown"); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
