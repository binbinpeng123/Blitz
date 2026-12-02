package pkg

import (
	"strings"
	"time"

	"github.com/binbinpeng123/blitz/pkg/conf"
)

func Retry(times int, f func() error) error {
	var err error
	for i := 0; i < times; i++ {
		err = f()
		if err == nil {
			return nil
		}
		time.Sleep(time.Duration(i+1) * 100 * time.Millisecond)
	}
	return err
}

func IsRedisNilError(err error) bool {
	if err == nil {
		return false
	}

	return strings.Contains(err.Error(), "redis: nil")
}

func GetWorkflowShard(k8s string) conf.WorkflowShard {
	argoConfig, ok := conf.Conf.WorkflowConfig[k8s]
	if !ok {
		return conf.WorkflowShard{}
	}
	return conf.WorkflowShard{
		InstanceIDPrefix: argoConfig.InstanceIDPrefix,
		Shards:           argoConfig.Shards,
		ScaleDown:        argoConfig.ScaleDown,
	}
}

func GetAgentMode(containAsyncTask bool) string {
	if containAsyncTask {
		return LabelValueWorkflowAgentModeDefault
	}
	return LabelValueWorkflowAgentModeStandAlone
}
