//go:build redix_whitebox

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
	"fmt"
	"reflect"
	"testing"
)

type _ValueError struct {
	v   any
	err error
}

func ve(v any, err error) _ValueError {
	return _ValueError{v, err}
}

var _ReplyTests = []struct {
	name     any
	actual   _ValueError
	expected _ValueError
}{
	{
		"values([v1, v2])",
		ve(valuesReply([]any{[]byte("v1"), []byte("v2")})),
		ve([]any{[]byte("v1"), []byte("v2")}, nil),
	},
	{
		"values(nil)",
		ve(valuesReply(nil)),
		ve([]any(nil), _ErrNil),
	},
	{
		"float64(1.0)",
		ve(float64Reply([]byte("1.0"))),
		ve(float64(1.0), nil),
	},
	{
		"float64(nil)",
		ve(float64Reply(nil)),
		ve(float64(0.0), _ErrNil),
	},
}

func TestReply(t *testing.T) {
	for _, rt := range _ReplyTests {
		if rt.actual.err != rt.expected.err && rt.actual.err.Error() != rt.expected.err.Error() {
			t.Errorf("%s returned err %v, want %v", rt.name, rt.actual.err, rt.expected.err)
			continue
		}
		if !reflect.DeepEqual(rt.actual.v, rt.expected.v) {
			t.Errorf("%s=%+v, want %+v", rt.name, rt.actual.v, rt.expected.v)
		}
	}
}

// dial wraps DialDefaultServer() with a more suitable function name for examples.
func dialExample() (_ConnWithCtx, error) {
	return DialDefaultServer()
}

func Example_replyBool() {
	c, err := dialExample()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	if _, err = c.Do("SET", "foo", 1); err != nil {
		fmt.Println(err)
		return
	}
	reply, err := c.Do("EXISTS", "foo")
	if err != nil {
		fmt.Println(err)
		return
	}
	exists, err := boolReply(reply)
	if err != nil {
		fmt.Println(err)
		return
	}

	fmt.Printf("%#v\n", exists)
	// Output:
	// true
}

func Example_replyInt64() {
	c, err := dialExample()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	_, err = c.Do("SET", "k1", 1)
	if err != nil {
		fmt.Println(err)
		return
	}
	reply, err := c.Do("GET", "k1")
	if err != nil {
		fmt.Println(err)
		return
	}
	n, err := int64Reply(reply)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", n)
	reply, err = c.Do("INCR", "k1")
	if err != nil {
		fmt.Println(err)
		return
	}
	n, err = int64Reply(reply)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", n)
	// Output:
	// 1
	// 2
}

func ExampleBaseRes_MGet() {
	c, err := dialExample()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	_, err = c.Do("SADD", "set_with_integers", 4, 5, 6)
	if err != nil {
		fmt.Println(err)
		return
	}
	smembersRes := Cmd.Raw("SMEMBERS", "set_with_integers").Exec((pooledTestConn(c)))
	ints, _, err := smembersRes.MGet[int64]()
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", ints)
	// Output:
	// []int64{4, 5, 6}
}

func Example_replyString() {
	c, err := dialExample()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	_, err = c.Do("SET", "hello", "world")
	if err != nil {
		fmt.Println(err)
		return
	}
	reply, err := c.Do("GET", "hello")
	if err != nil {
		fmt.Println(err)
		return
	}
	s, err := stringReply(reply)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Printf("%#v\n", s)
	// Output:
	// "world"
}
