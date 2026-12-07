// Package check provides standard-library assertions for redix tests.
package check

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

type _Assertions struct{ fatal bool }

var (
	// Assert reports a failure and lets the test continue.
	Assert _Assertions
	// Require stops the current test on failure.
	Require = _Assertions{fatal: true}
)

func (a _Assertions) check(t testing.TB, ok bool, msg []any, format string, args ...any) bool {
	if ok {
		return true
	}
	t.Helper()
	text := fmt.Sprintf(format, args...)
	if len(msg) == 1 {
		text += ": " + fmt.Sprint(msg[0])
	} else if len(msg) > 1 {
		text += ": " + fmt.Sprintf(msg[0].(string), msg[1:]...)
	}
	if a.fatal {
		t.Fatal(text)
	} else {
		t.Error(text)
	}
	return false
}

func (a _Assertions) True(t testing.TB, got bool, msg ...any) bool {
	t.Helper()
	return a.check(t, got, msg, "expected true")
}

func (a _Assertions) False(t testing.TB, got bool, msg ...any) bool {
	t.Helper()
	return a.check(t, !got, msg, "expected false")
}

func (a _Assertions) Equal(t testing.TB, want, got any, msg ...any) bool {
	t.Helper()
	return a.check(t, reflect.DeepEqual(want, got), msg, "got %#v (%T), want %#v (%T)", got, got, want, want)
}

func (a _Assertions) EqualValues[T comparable](t testing.TB, want, got T, msg ...any) bool {
	t.Helper()
	return a.check(t, want == got, msg, "got %v, want %v", got, want)
}

func (a _Assertions) Zero[T comparable](t testing.TB, got T, msg ...any) bool {
	t.Helper()
	var zero T
	return a.check(t, got == zero, msg, "got %v, want the zero value", got)
}

func (a _Assertions) Nil(t testing.TB, got any, msg ...any) bool {
	t.Helper()
	return a.check(t, isNil(got), msg, "got %#v, want nil", got)
}

func (a _Assertions) NotNil(t testing.TB, got any, msg ...any) bool {
	t.Helper()
	return a.check(t, !isNil(got), msg, "expected a non-nil value")
}

func isNil(value any) bool {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func (a _Assertions) NoError(t testing.TB, err error, msg ...any) bool {
	t.Helper()
	return a.check(t, err == nil, msg, "unexpected error: %v", err)
}

func (a _Assertions) Error(t testing.TB, err error, msg ...any) bool {
	t.Helper()
	return a.check(t, err != nil, msg, "expected an error")
}

func (a _Assertions) ErrorIs(t testing.TB, err, want error, msg ...any) bool {
	t.Helper()
	return a.check(t, errors.Is(err, want), msg, "got error %v, want %v in the error chain", err, want)
}

func (a _Assertions) ErrorAs(t testing.TB, err error, target any, msg ...any) bool {
	t.Helper()
	return a.check(t, errors.As(err, target), msg, "got error %v, want an error assignable to %T", err, target)
}

func (a _Assertions) ErrorContains(t testing.TB, err error, want string, msg ...any) bool {
	t.Helper()
	return a.check(t, err != nil && strings.Contains(err.Error(), want), msg, "got error %v, want text containing %q", err, want)
}

func (a _Assertions) Contains(t testing.TB, got, want string, msg ...any) bool {
	t.Helper()
	return a.check(t, strings.Contains(got, want), msg, "got %q, want text containing %q", got, want)
}

func (a _Assertions) InDelta(t testing.TB, want, got, delta float64, msg ...any) bool {
	t.Helper()
	return a.check(t, math.Abs(want-got) <= delta, msg, "got %g, want %g within %g", got, want, delta)
}

func (a _Assertions) ElementsMatch[T comparable](t testing.TB, want, got []T, msg ...any) bool {
	t.Helper()
	if len(want) == len(got) {
		remaining := make(map[T]int, len(want))
		for _, value := range want {
			remaining[value]++
		}
		for _, value := range got {
			if remaining[value] == 0 {
				return a.check(t, false, msg, "got %v, want the elements of %v", got, want)
			}
			remaining[value]--
		}
		return true
	}
	return a.check(t, false, msg, "got %v, want the elements of %v", got, want)
}
