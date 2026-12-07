//go:build race

package test

func init() {
	whiteboxFlags = []string{"-race"}
}
