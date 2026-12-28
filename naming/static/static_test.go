package static

import (
	"context"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
)

func TestStaticDiscoveryWatchAndUpdate(t *testing.T) {
	d := New(map[string][]naming.Instance{
		"users": {{ID: "1", Address: "127.0.0.1:9000", Status: naming.StatusUp, Weight: 100}},
	})
	defer d.Close()

	w, err := d.Watch(context.Background(), "users")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	first, err := w.Next(ctx)
	if err != nil || len(first) != 1 || first[0].Address != "127.0.0.1:9000" {
		t.Fatalf("first snapshot = %+v, err=%v", first, err)
	}

	d.Set("users", []naming.Instance{
		{ID: "1", Address: "127.0.0.1:9000", Status: naming.StatusUp, Weight: 50},
		{ID: "2", Address: "127.0.0.1:9001", Status: naming.StatusUp, Weight: 150},
	})
	second, err := w.Next(ctx)
	if err != nil || len(second) != 2 {
		t.Fatalf("second snapshot = %+v, err=%v", second, err)
	}
}
