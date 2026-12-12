//go:build redix_whitebox

package redix

import "testing"

func TestLookupCmdInfo(t *testing.T) {
	for _, n := range []string{"watch", "WATCH", "wAtch"} {
		if lookupCmdInfo(n) == (_CmdInfo{}) {
			t.Errorf("lookupCmdInfo(%q) = _CmdInfo{}, expected non-zero value", n)
		}
	}
}

func benchmarkLookupCmdInfo(b *testing.B, names ...string) {
	for i := 0; i < b.N; i++ {
		for _, c := range names {
			lookupCmdInfo(c)
		}
	}
}

func BenchmarkLookupCmdInfoCorrectCase(b *testing.B) {
	benchmarkLookupCmdInfo(b, "watch", "WATCH", "monitor", "MONITOR")
}

func BenchmarkLookupCmdInfoMixedCase(b *testing.B) {
	benchmarkLookupCmdInfo(b, "wAtch", "WaTCH", "monItor", "MONiTOR")
}
