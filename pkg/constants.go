package pkg

const (
	JobPhasePending      string = "Pending"
	JobPhaseQueuing      string = "Queuing"
	JobPhaseInitializing string = "Initializing"
	JobPhaseRunning      string = "Running"
	JobPhaseTerminating  string = "Terminating"
	JobPhaseStopped      string = "Stopped"
	JobPhaseSucceeded    string = "Succeeded"
	JobPhaseFailed       string = "Failed"
)

// JobPriority 任务优先级
const (
	Low     string = "low"
	Medium  string = "medium"
	High    string = "high"
	Urgent  string = "urgent"
	Highest string = "highest"
)

const (
	InfraComputingLabelKey = "infra-computing"
	InfraComputingLabelVal = "v2"
)

const (
	TrainJob       = "train"
	DataProcessJob = "data-process"
	FillBackJob    = "fillback"
)

const (
	WorkflowActive               = 0
	WorkflowArchived             = 1
	DAGNamespace                 = "argo"
	LabelKeyControllerInstanceID = "workflows.argoproj.io/controller-instanceid"
	// LabelKeyWorkflowDagName Workflow的归档状态，原始定义在argo中
	LabelKeyWorkflowArchivingStatus = "workflows.argoproj.io/workflow-archiving-status"
	// LabelKeyWorkflowRequiredPlugins Workflow使用的插件列表
	LabelKeyWorkflowRequiredPlugins = "workflows.argoproj.io/required-plugins"

	// LabelValueWorkflowPluginAsyncTask AsyncTask异步任务插件，需要执行python代码，无法使用standalone模式
	LabelValueWorkflowPluginAsyncTask = "async-task"

	// LabelKeyWorkflowAgentMode Workflow使用的Agent模式，当前只有standalone和agentPod两种模式
	LabelKeyWorkflowAgentMode = "computing.aidi.hobot.cc/agent-mode"

	// LabelValueWorkflowAgentModeDefault Workflow使用的Agent模式，默认值表示使用AgentPod模式
	LabelValueWorkflowAgentModeDefault = ""
	// LabelValueWorkflowAgentModeStandAlone Workflow使用的Agent模式，使用StandAlone模式
	LabelValueWorkflowAgentModeStandAlone = "standalone"
)

func BuildPriorityClass(p string) string {
	switch p {
	case Highest:
		return "whitelist"
	case Urgent:
		return "urgent"
	case High:
		return "high"
	case Medium:
		return "medium"
	case Low:
		return "low"
	default:
		return "low"
	}
}

func JobPriorityRank(p string) int {
	switch p {
	case Highest:
		return 5
	case Urgent:
		return 4
	case High:
		return 3
	case Medium:
		return 2
	case Low:
		return 1
	default:
		return 1
	}
}
