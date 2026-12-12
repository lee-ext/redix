// Copyright 2012 Gary Burd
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
	"fmt"
	"log/slog"
	"sync/atomic"
)

// A nil pointer selects slog. A stored nil function disables reporting.
var _ErrHandler atomic.Pointer[func(error)]

// SetErrHandler sets a global handler for cleanup and background errors that
// cannot be returned to the caller. By default, redix logs them with slog.Error.
// Pass nil to disable global error reporting. Debug logs and Cluster.BgError
// are independent of this setting.
//
// The handler runs synchronously and may be called concurrently. Return
// promptly and avoid calling back into the same connection, pool or cluster.
// It is safe to replace the handler concurrently.
func SetErrHandler(handler func(error)) {
	_ErrHandler.Store(&handler)
}

// Check before building fields. The handler can change levels at runtime.
func debugLogger(ctx context.Context) *slog.Logger {
	logger := slog.Default()
	if logger.Enabled(ctx, slog.LevelDebug) {
		return logger
	}
	return nil
}

func debugDiscard(ctx context.Context, reason string) {
	if log := debugLogger(ctx); log != nil {
		log.DebugContext(ctx, "redix: connection discarded", "reason", reason)
	}
}

func reportErr(err error) {
	if err != nil {
		dispatchErr(err, "")
	}
}

// Only cluster background errors need extra context in the callback.
func dispatchErr(err error, source string) {
	handler := _ErrHandler.Load()
	if handler == nil {
		if source == "" {
			source = "redix: connection cleanup failed"
		}
		slog.Error(source, "err", err)
		return
	}
	if *handler == nil {
		return
	}
	if source != "" {
		err = fmt.Errorf("%s: %w", source, err)
	}
	(*handler)(err)
}
