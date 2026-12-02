package conf

import (
	"hash/fnv"
	"reflect"
	"strconv"
	"testing"
)

func TestWorkflowShardGetInstanceIDPrefix(t *testing.T) {
	tests := []struct {
		name string
		item WorkflowShard
		want string
	}{
		{name: "default when empty", item: WorkflowShard{}, want: "workflow-controller-"},
		{name: "custom prefix", item: WorkflowShard{InstanceIDPrefix: "wf-"}, want: "wf-"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.item.GetInstanceIDPrefix(); got != tt.want {
				t.Fatalf("GetInstanceIDPrefix() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWorkflowShardGetWorkflowInformerInstanceIDs(t *testing.T) {
	t.Run("empty shards only watches unsharded workflows", func(t *testing.T) {
		got := (&WorkflowShard{}).GetWorkflowInformerInstanceIDs()
		want := []string{""}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("GetWorkflowInformerInstanceIDs() = %v, want %v", got, want)
		}
	})

	t.Run("one informer per shard plus unsharded", func(t *testing.T) {
		got := (&WorkflowShard{InstanceIDPrefix: "wf-", Shards: 3}).GetWorkflowInformerInstanceIDs()
		want := []string{"", "wf-0", "wf-1", "wf-2"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("GetWorkflowInformerInstanceIDs() = %v, want %v", got, want)
		}
	})
}

func TestWorkflowShardGetWorkflowInstanceID(t *testing.T) {
	t.Run("no sharding returns empty instance id", func(t *testing.T) {
		if got := (&WorkflowShard{InstanceIDPrefix: "wf-"}).GetWorkflowInstanceID("dag"); got != "" {
			t.Fatalf("GetWorkflowInstanceID() = %q, want empty", got)
		}
		if got := (&WorkflowShard{Shards: -1}).GetWorkflowInstanceID("dag"); got != "" {
			t.Fatalf("GetWorkflowInstanceID() with negative shards = %q, want empty", got)
		}
	})

	t.Run("deterministic fnv32a sharding", func(t *testing.T) {
		shard := &WorkflowShard{InstanceIDPrefix: "wf-", Shards: 5}
		const dag = "dag-abc"

		h := fnv.New32a()
		_, _ = h.Write([]byte(dag))
		want := "wf-" + strconv.Itoa(int(h.Sum32()%5))

		if got := shard.GetWorkflowInstanceID(dag); got != want {
			t.Fatalf("GetWorkflowInstanceID() = %q, want %q", got, want)
		}
		if again := shard.GetWorkflowInstanceID(dag); again != want {
			t.Fatalf("GetWorkflowInstanceID() not deterministic: %q != %q", again, want)
		}
	})

	t.Run("result always maps into shard range", func(t *testing.T) {
		shard := &WorkflowShard{InstanceIDPrefix: "wf-", Shards: 3}
		valid := map[string]bool{"wf-0": true, "wf-1": true, "wf-2": true}
		for _, dag := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
			if got := shard.GetWorkflowInstanceID(dag); !valid[got] {
				t.Fatalf("GetWorkflowInstanceID(%q) = %q, want one of wf-0..wf-2", dag, got)
			}
		}
	})
}
