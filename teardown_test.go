// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package generator

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// SDK v0.18.4 waits for Read in Teardown and skips the connector's Teardown
// when Read does not return within 30 s of its context ending. Read must
// return as soon as its context ends in every phase where it can block: the
// rate limiter, the burst sleep and the exhausted recordCount. The source runs
// behind the real middleware chain (NewSource), so the connector's Read runs in
// the SDK's read-ahead goroutine and Teardown waits for that goroutine.
//
// A case only proves something if the read-ahead goroutine is inside the
// blocking call when Teardown runs. If it is parked on a full read-ahead buffer
// instead, Teardown stops it without the connector's ctx handling ever being
// exercised. Cases that name blockedIn assert that the call is on a goroutine
// stack before Teardown.
func TestTeardown_WhileReadIsBlocked(t *testing.T) {
	tests := []struct {
		name string
		cfg  map[string]string
		// readN is the number of Reads that complete before the blocked one.
		readN int
		// blockedIn, when set, is a function that must be on some goroutine's
		// stack before Teardown runs.
		blockedIn string
	}{
		{
			name:      "rate limiter",
			cfg:       map[string]string{"rate": "0.001", "format.type": "raw", "format.options.id": "int"},
			readN:     1,
			blockedIn: "rate.(*Limiter).Wait",
		},
		{
			// A 1ns generate window has ended before the read-ahead goroutine's
			// first Read, so that Read goes straight into the 1h sleep and no
			// record ever reaches the read-ahead buffer. With a longer window
			// the goroutine fills the buffer and parks on the channel send,
			// and Teardown never meets the sleep.
			name: "burst sleep",
			cfg: map[string]string{
				"burst.generateTime": "1ns", "burst.sleepTime": "1h",
				"format.type": "raw", "format.options.id": "int",
			},
			readN:     0,
			blockedIn: "conduit-connector-generator.(*Source).sleepBetweenBursts",
		},
		{
			name:  "record count reached",
			cfg:   map[string]string{"recordCount": "1", "format.type": "raw", "format.options.id": "int"},
			readN: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
			is := is.New(t)
			ctx := context.Background()

			s := NewSource()
			is.NoErr(sdk.Util.ParseConfig(ctx, tc.cfg, s.Config(), Connector.NewSpecification().SourceParams))
			is.NoErr(s.Open(ctx, nil))

			for range tc.readN {
				_, err := s.Read(ctx)
				is.NoErr(err)
			}

			readCtx, cancel := context.WithCancel(ctx)
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				_, _ = s.Read(readCtx)
			}()
			time.Sleep(200 * time.Millisecond) // let Read reach its blocking point
			if tc.blockedIn != "" {
				waitForStack(t, tc.blockedIn)
			}

			cancel() // what the SDK does to the Read context at Stop and Teardown
			select {
			case <-readDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Read did not return after its context ended")
			}

			teardownDone := make(chan error, 1)
			go func() { teardownDone <- s.Teardown(ctx) }()
			select {
			case err := <-teardownDone:
				is.NoErr(err)
			case <-time.After(5 * time.Second):
				t.Fatal("Teardown did not return")
			}
		})
	}
}

// waitForStack fails the test unless fn shows up on some goroutine's stack
// within 5 s.
func waitForStack(t *testing.T, fn string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.Stack(buf, true)
		if strings.Contains(string(buf[:n]), fn) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no goroutine is blocked in %s; the case does not exercise it", fn)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Teardown without Open must not fail or panic.
func TestTeardown_WithoutOpen(t *testing.T) {
	is.New(t).NoErr(NewSource().Teardown(context.Background()))
}
