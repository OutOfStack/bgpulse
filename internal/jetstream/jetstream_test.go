package jetstream

import (
	"testing"
	"time"
)

func TestHeadroom(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name              string
		age               time.Duration
		used, remaining   uint64
		wantAge, wantLeft float64
	}{
		{"pending", time.Minute, 42, 58, 60, 1140},
		{"age expired", 21 * time.Minute, 101, 0, 1260, 0},
		{"clock skew", -time.Second, 100, 0, 0, 1200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := now.Add(-tc.age)
			p := Pipeline{RawBytes: tc.used, RawMaxBytes: 100, UnprojectedSince: &at}
			p.headroom(now, 20*time.Minute)
			if p.RawHeadroomBytes != tc.remaining || *p.RawHeadroomSeconds != tc.wantLeft || *p.OldestPendingSeconds != tc.wantAge {
				t.Errorf("unexpected headroom %+v", p)
			}
		})
	}
	p := Pipeline{Pending: 1}
	p.headroom(now, 20*time.Minute)
	if p.OldestPendingSeconds != nil || p.RawHeadroomSeconds != nil {
		t.Fatal("invented timestamp for missing record")
	}
}
