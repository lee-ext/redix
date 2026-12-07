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
	"log/slog"
	"sync/atomic"
)

var errLog atomic.Pointer[func(error)]

// SetErrLog sets the handler for cleanup and background errors.
// By default, errors are reported through log/slog's default logger.
// A nil handler disables reporting. The handler may be called concurrently.
func SetErrLog(handler func(error)) {
	errLog.Store(&handler)
}

func reportErr(err error) {
	if err == nil {
		return
	}
	if handler := errLog.Load(); handler == nil {
		slog.Error("redix: default error log", "err", err)
	} else if *handler != nil {
		(*handler)(err)
	}
}
