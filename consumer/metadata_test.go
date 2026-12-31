package consumer

import (
	"context"
	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/gorm"
	"strings"
	"testing"
)

func TestDeliveryScope(t *testing.T) {
	type key struct{}
	const p = "00-11111111111111111111111111111111-aaaaaaaaaaaaaaaa-01"
	valid := Header{"traceparent", p}
	for _, headers := range [][]Header{{valid, {"tracestate", "z=ok"}, {"baggage", "secret"}}, {valid, {"TraceParent", p}}, {valid, {"tracestate", "x=1,x=2"}}, {valid, {"tracestate", "a=" + strings.Repeat("x", 254)}}, {{"traceparent", "bad"}}, nil} {
		source, repo := newFakeSource(), newFakeRepository()
		d := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000010", Partition{Stream: "worker", Topic: "task.completed", ID: 1}, 4)
		d.Headers = headers
		calls, ends := 0, 0
		c := newTestConsumer(t, Config{}, source, repo, &fakeTransactor{repository: repo}, HandlerFunc(func(ctx context.Context, _ *gorm.DB, _ protocol.Message) error {
			calls++
			if ctx.Value(key{}) != true {
				t.Fatal("not scoped")
			}
			return nil
		}))
		c.scope = func(ctx context.Context, parent, state string) (context.Context, func(Outcome, error)) {
			if len(headers) == 3 {
				if parent != p || state != "z=ok" {
					t.Fatal("missing provenance")
				}
			} else if parent != "" || state != "" {
				t.Fatal("accepted invalid provenance")
			}
			return context.WithValue(ctx, key{}, true), func(out Outcome, err error) {
				if err != nil || len(source.commits) != ends+1 {
					t.Fatal("scope ended early")
				}
				ends++
			}
		}
		for range 2 {
			if _, err := c.Process(t.Context(), d); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 1 || ends != 2 || source.commits[1].Position.Offset != 4 {
			t.Fatal("replay changed")
		}
	}
}
