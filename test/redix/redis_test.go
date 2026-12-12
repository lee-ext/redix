//go:build redix_whitebox

// Copyright 2017 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redix

import (
	"context"
	"testing"
	"time"
)

type contextDeadTestConn int

func (cc contextDeadTestConn) doCommand(ctx context.Context, q command) (Value, error) {
	if ctx == nil || ctx == baseCtx() {
		return cc.Do(q.cmd, q.args...)
	}
	return cc.DoCtx(ctx, q.cmd, q.args...)
}
func (cc contextDeadTestConn) sendWithCtx(ctx context.Context, q command) error { return ctx.Err() }

func (cc contextDeadTestConn) Do(string, ...any) (Value, error) {
	return testData(int64(-1)), nil
}
func (cc contextDeadTestConn) DoCtx(ctx context.Context, cmd string, args ...any) (Value, error) {
	return testData(int64(1)), nil
}
func (cc contextDeadTestConn) Receive() (Value, error) {
	return testData(int64(-1)), nil
}
func (cc contextDeadTestConn) ReceiveCtx(ctx context.Context) (Value, error) {
	return testData(int64(1)), nil
}
func (cc contextDeadTestConn) Send(string, ...any) error { return nil }
func (cc contextDeadTestConn) Err() error                { return nil }
func (cc contextDeadTestConn) Close() error              { return nil }
func (cc contextDeadTestConn) Flush() error              { return nil }

func testcontext(t *testing.T, c connWithCtx) {
	r, e := c.Do("PING")
	if testReplyValue(r) != int64(-1) || e != nil {
		t.Errorf("Do() = %v, %v, want %v, %v", r, e, -1, nil)
	}
	ctx, f := context.WithTimeout(baseCtx(), time.Minute)
	defer f()
	r, e = c.DoCtx(ctx, "PING")
	if testReplyValue(r) != int64(1) || e != nil {
		t.Errorf("DoCtx() = %v, %v, want %v, %v", r, e, 1, nil)
	}
	r, e = c.Receive()
	if testReplyValue(r) != int64(-1) || e != nil {
		t.Errorf("Receive() = %v, %v, want %v, %v", r, e, -1, nil)
	}
	r, e = c.ReceiveCtx(ctx)
	if testReplyValue(r) != int64(1) || e != nil {
		t.Errorf("ReceiveCtx() = %v, %v, want %v, %v", r, e, 1, nil)
	}
}

func TestConnContext(t *testing.T) {
	testcontext(t, contextDeadTestConn(0))
}

func TestPoolConnContext(t *testing.T) {
	p := Pool{dialCtxFn: func(context.Context) (connWithCtx, error) { return contextDeadTestConn(0), nil }}
	c := getPoolConn(&p)
	defer c.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, tc := range []struct {
		ctx  context.Context
		want int64
	}{{baseCtx(), -1}, {ctx, 1}} {
		res := Cmd.Ping().ExecWithCtx(tc.ctx, c)
		got, _, err := res.Get[int64]()
		if got != tc.want || err != nil {
			t.Errorf("ExecWithCtx() = %v, %v, want %v, nil", got, err, tc.want)
		}
		got, _, err = c.ReceiveWithCtx(tc.ctx).Get[int64]()
		if got != tc.want || err != nil {
			t.Errorf("ReceiveWithCtx() = %v, %v, want %v, nil", got, err, tc.want)
		}
	}
}
