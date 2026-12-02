package agent

import (
	"encoding/json"
	"testing"
)

// The processor identity is a value type on the wire: present with its
// fields, absent altogether on a machine that reported none.
func TestMachineFactsJSON(t *testing.T) {
	t.Parallel()
	withCPU := MachineFacts{
		KernelRelease: "6.8.0", SystemVendor: "QEMU", Virtualized: true,
		CPU: &CPU{ModelName: "EPYC", VendorId: "AuthenticAMD", Sockets: 2, CoresPerSocket: 16, ThreadsPerCore: 2, BaseMhz: 2400, MaxMhz: 3400, NumaNodes: 2},
	}
	cases := []struct {
		name  string
		facts MachineFacts
		want  string
	}{
		{name: "with a processor", facts: withCPU,
			want: `{"kernelRelease":"6.8.0","cpu":{"modelName":"EPYC","vendorId":"AuthenticAMD","sockets":2,"coresPerSocket":16,"threadsPerCore":2,"baseMhz":2400,"maxMhz":3400,"numaNodes":2},"systemVendor":"QEMU","virtualized":true}`},
		{name: "without one", facts: MachineFacts{KernelRelease: "6.8.0"}, want: `{"kernelRelease":"6.8.0"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			raw, err := json.Marshal(c.facts)
			if err != nil {
				t.Fatal(err)
			}
			if string(raw) != c.want {
				t.Fatalf("json %s, want %s", raw, c.want)
			}
			var back MachineFacts
			if err := json.Unmarshal(raw, &back); err != nil {
				t.Fatal(err)
			}
			cpu := back.CPU
			if (cpu == nil) != (c.facts.CPU == nil) || back.Virtualized != c.facts.Virtualized || back.SystemVendor != c.facts.SystemVendor {
				t.Fatalf("round trip = %+v", back)
			}
		})
	}
}
