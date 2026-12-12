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
	"log/slog"
	"sync/atomic"
)

var (
	_LogOverride    atomic.Pointer[slog.Logger]
	_DisabledLogger = slog.New(slog.DiscardHandler)
)

// SetLogger sets the logger for all pools and clusters. By default redix
// follows slog.Default(). Pass nil to disable logging. The logger's level
// controls debug events such as connection expiry and cluster redirects.
// Concurrent use is safe.
func SetLogger(logger *slog.Logger) {
	if logger == nil {
		logger = _DisabledLogger
	}
	_LogOverride.Store(logger)
}

func currentLogger() *slog.Logger {
	if logger := _LogOverride.Load(); logger != nil {
		return logger
	}
	return slog.Default()
}

// Check before building fields. The handler can change levels at runtime.
func debugLogger(ctx context.Context) *slog.Logger {
	logger := currentLogger()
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
		currentLogger().Error("redix: connection cleanup failed", "err", err)
	}
}
