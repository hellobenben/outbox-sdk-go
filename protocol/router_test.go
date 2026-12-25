package protocol_test

import (
	"errors"
	"testing"

	"github.com/hellobenben/outbox-sdk-go/protocol"
)

func TestRouterExactSourceRouteAndVersion(t *testing.T) {
	router, err := protocol.NewRouter([]protocol.Target{
		{Source: "llm-gateway", EventType: "call.succeeded", Route: "generation", Versions: []uint64{2}},
		{Source: "llm-gateway", EventType: "call.succeeded", Route: "agent", Versions: []uint64{2}},
		{Source: "worker", EventType: "task.completed", Versions: []uint64{1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	event := validEnvelope()
	destination, err := router.Resolve(event)
	if err != nil {
		t.Fatal(err)
	}
	if destination.Stream != "llm-gateway" || destination.Topic != "call.succeeded.generation" || destination.PartitionKey != "call-123" {
		t.Fatalf("unexpected destination: %+v", destination)
	}
	event.Source = "other"
	if _, err := router.Resolve(event); !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("source substitution accepted: %v", err)
	}
	event = validEnvelope()
	event.EventVersion = 3
	if _, err := router.Resolve(event); !errors.Is(err, protocol.ErrUnsupportedVersion) {
		t.Fatalf("unknown version accepted: %v", err)
	}
}

func TestRouterRejectsDuplicateAndTopicCollision(t *testing.T) {
	for name, targets := range map[string][]protocol.Target{
		"duplicate": {
			{Source: "s", EventType: "a.b", Versions: []uint64{1}},
			{Source: "s", EventType: "a.b", Versions: []uint64{1}},
		},
		"route collision": {
			{Source: "s", EventType: "a.b.c", Versions: []uint64{1}},
			{Source: "s", EventType: "a.b", Route: "c", Versions: []uint64{1}},
		},
		"empty segment": {
			{Source: "s", EventType: "a..b", Versions: []uint64{1}},
		},
		"missing versions": {
			{Source: "s", EventType: "a.b"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := protocol.NewRouter(targets); !errors.Is(err, protocol.ErrInvalidTopology) {
				t.Fatalf("expected ErrInvalidTopology, got %v", err)
			}
		})
	}
}
