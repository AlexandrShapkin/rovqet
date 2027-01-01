package main

import (
	"testing"
)

func TestDeterministicPayloadAndPlanMatchM0b(t *testing.T) {
	body := payload(42, 7, 2, 256)
	if got, want := digest(body), "5892fcc60ee01c9533f966f6a47edf09dab3cfc6c704145e0858ecf7b42370db"; got != want {
		t.Fatalf("payload digest mismatch: %s != %s", got, want)
	}
	config := workloadConfig{
		Seed: 42, Messages: 3, Recipients: 2, PayloadBytes: 256,
		Rate: 10, IntervalNS: 100_000_000, FirstT0NS: 50_000_000,
		Publishers: 2, MaxGeneratorLateness: 5_000_000,
		MaxDeliveryLatencyNS: 100_000_000,
	}
	p, err := buildPlan(config)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := p.PlanDigest, "14f9db5c44f9dd72939b5761eb378ddd91c07010bd1e9eecd19377599e609a96"; got != want {
		t.Fatalf("plan digest mismatch: %s != %s", got, want)
	}
	if len(p.Messages) != 3 || p.Messages[2].Publisher != 0 || p.Messages[2].T0NS != 250_000_000 {
		t.Fatalf("unexpected plan message mapping: %+v", p.Messages)
	}
}
