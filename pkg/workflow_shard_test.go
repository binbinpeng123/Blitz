package pkg

import (
	"testing"

	"github.com/binbinpeng123/blitz/pkg/conf"
)

func TestGetWorkflowShard(t *testing.T) {
	old := conf.Conf
	t.Cleanup(func() { conf.Conf = old })

	conf.Conf.WorkflowConfig = map[string]conf.ArgoConfig{
		"c1": {InstanceIDPrefix: "wf-", Shards: 3, ScaleDown: 1},
	}

	t.Run("returns shard config for known cluster", func(t *testing.T) {
		got := GetWorkflowShard("c1")
		want := conf.WorkflowShard{InstanceIDPrefix: "wf-", Shards: 3, ScaleDown: 1}
		if got != want {
			t.Fatalf("GetWorkflowShard(c1) = %+v, want %+v", got, want)
		}
	})

	t.Run("returns zero value for unknown cluster", func(t *testing.T) {
		if got := GetWorkflowShard("missing"); got != (conf.WorkflowShard{}) {
			t.Fatalf("GetWorkflowShard(missing) = %+v, want zero value", got)
		}
	})

	t.Run("handles nil config", func(t *testing.T) {
		conf.Conf.WorkflowConfig = nil
		if got := GetWorkflowShard("c1"); got != (conf.WorkflowShard{}) {
			t.Fatalf("GetWorkflowShard(c1) = %+v, want zero value", got)
		}
	})
}

func TestGetAgentMode(t *testing.T) {
	tests := []struct {
		name             string
		containAsyncTask bool
		want             string
	}{
		{name: "async task uses default agent pod mode", containAsyncTask: true, want: LabelValueWorkflowAgentModeDefault},
		{name: "no async task uses standalone mode", containAsyncTask: false, want: LabelValueWorkflowAgentModeStandAlone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GetAgentMode(tt.containAsyncTask); got != tt.want {
				t.Fatalf("GetAgentMode(%v) = %q, want %q", tt.containAsyncTask, got, tt.want)
			}
		})
	}
}
