//go:build race

package test

func init() {
	_WhiteboxFlags = []string{"-race"}
}
