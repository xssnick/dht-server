package dht

import "testing"

var benchmarkPrioritySink int

func BenchmarkBuildPriorityList(b *testing.B) {
	for _, size := range []int{100, 1000, 5120} {
		b.Run(nodeCountName(size), func(b *testing.B) {
			client := benchmarkRoutingClient(size)
			target := make([]byte, 32)
			for i := range target {
				target[i] = 0x5a
			}

			b.ReportAllocs()
			for b.Loop() {
				list := client.buildPriorityList(target)
				benchmarkPrioritySink = list.Len()
			}
		})
	}
}

func nodeCountName(size int) string {
	switch size {
	case 100:
		return "nodes=100"
	case 1000:
		return "nodes=1000"
	case 5120:
		return "nodes=5120"
	default:
		return "nodes=other"
	}
}
