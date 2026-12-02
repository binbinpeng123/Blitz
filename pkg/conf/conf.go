package conf

import (
	"fmt"
	"hash/fnv"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	DefaultUserMaxWorkflowCount           = 10000
	DefaultDBMaxOpenConns                 = 32
	DefaultDBMaxIdleConns                 = 8
	DefaultDBConnMaxLifetimeSeconds       = 30 * 60
	DefaultDBConnMaxIdleTimeSeconds       = 2 * 60
	DefaultRefreshJobRankIntervalMinutes  = 5
	DefaultRefreshRetryDagIntervalSeconds = 30

	// dedup cache 默认覆盖弹性短任务 + 长训练（≤15d）画像。
	DefaultBillingDedupCacheCapacity = 1_000_000      // ~200MB 内存占用
	DefaultBillingDedupTTLSeconds    = 15 * 24 * 3600 // 15 天

	// producer flush 默认 10ms：低延迟优先，安全调整范围 5–100ms。
	DefaultBillingProducerFlushFrequencyMs = 10

	// ReportFault 重试配置默认值
	DefaultReportFaultMaxRetries        = 3 // 最大重试次数
	DefaultReportFaultRetryIntervalSecs = 3 // 重试间隔秒数
)

var Conf Config

// Load 从 yaml 文件解析配置并覆盖全局 Conf。
func Load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file %s: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return fmt.Errorf("parse config file %s: %w", path, err)
	}
	Conf = cfg
	return nil
}

type Redis struct {
	MasterAddr     string `yaml:"master_addr" mapstructure:"master_addr"`
	SentinelAddr   string `yaml:"sentinel_addr" mapstructure:"sentinel_addr"`
	SentinelMaster string `yaml:"sentinel_master" mapstructure:"sentinel_master"`
	Password       string `yaml:"password" mapstructure:"password"`
	DB             int    `yaml:"db" mapstructure:"db"`
}

type Config struct {
	K8SKubeconfig                        map[string]string     `yaml:"k8s_kubeconfig"`
	DBDsn                                map[string]string     `yaml:"db_dsn"`
	DBMaxOpenConns                       int                   `yaml:"db_max_open_conns"`
	DBMaxIdleConns                       int                   `yaml:"db_max_idle_conns"`
	DBConnMaxLifetimeSeconds             int                   `yaml:"db_conn_max_lifetime_seconds"`
	DBConnMaxIdleTimeSeconds             int                   `yaml:"db_conn_max_idle_time_seconds"`
	RefreshJobRankIntervalMinutes        int                   `yaml:"refresh_job_rank_interval_minutes"`
	RefreshRetryDagIntervalSeconds       int                   `yaml:"refresh_retry_dag_interval_seconds"`
	RefreshTerminatingJobIntervalSeconds int                   `yaml:"refresh_terminating_job_interval_seconds"`
	MaximumQueuePendingJobs              int                   `yaml:"maximum_queue_pending_jobs"`
	SubmitJobNum                         int64                 `yaml:"submit_job_num"`
	WorkflowConfig                       map[string]ArgoConfig `yaml:"argo_config"`
	ArgoCallBackTimeDuration             int32                 `yaml:"argo_call_back_time_duration"`
	ArgoWfTTL                            int32                 `yaml:"argo_wf_ttl"`

	// Redis
	RedisConfig *Redis `yaml:"redis" mapstructure:"redis"`

	// 老 Kafka 集群，pkg/client/kafka.go 使用
	KafkaServers string `yaml:"kafka_servers"`

	FeishuRobotURL string `yaml:"feishu_robot_url"`
}

func (f *Config) Init() {
	if f.DBMaxOpenConns == 0 {
		f.DBMaxOpenConns = DefaultDBMaxOpenConns
	}
	if f.DBMaxIdleConns == 0 {
		f.DBMaxIdleConns = DefaultDBMaxIdleConns
	}
	if f.DBConnMaxLifetimeSeconds == 0 {
		f.DBConnMaxLifetimeSeconds = DefaultDBConnMaxLifetimeSeconds
	}
	if f.DBConnMaxIdleTimeSeconds == 0 {
		f.DBConnMaxIdleTimeSeconds = DefaultDBConnMaxIdleTimeSeconds
	}

	if f.RefreshJobRankIntervalMinutes == 0 {
		f.RefreshJobRankIntervalMinutes = DefaultRefreshJobRankIntervalMinutes
	}
	if f.RefreshRetryDagIntervalSeconds == 0 {
		f.RefreshRetryDagIntervalSeconds = DefaultRefreshRetryDagIntervalSeconds
	}
}

// ValidateDatabase validates database and periodic-task configuration after defaults are applied.
func (f *Config) ValidateDatabase() error {
	if len(f.K8SKubeconfig) == 0 {
		return fmt.Errorf("k8s config empty")
	}
	for cluster := range f.K8SKubeconfig {
		if strings.TrimSpace(f.DBDsn[cluster]) == "" {
			return fmt.Errorf("db_dsn missing for cluster %s", cluster)
		}
	}
	if f.DBMaxOpenConns <= 0 {
		return fmt.Errorf("db_max_open_conns must be positive, got %d", f.DBMaxOpenConns)
	}
	if f.DBMaxIdleConns < 0 {
		return fmt.Errorf("db_max_idle_conns must not be negative, got %d", f.DBMaxIdleConns)
	}
	if f.DBMaxIdleConns > f.DBMaxOpenConns {
		return fmt.Errorf("db_max_idle_conns %d exceeds db_max_open_conns %d", f.DBMaxIdleConns, f.DBMaxOpenConns)
	}
	if f.DBConnMaxLifetimeSeconds <= 0 {
		return fmt.Errorf("db_conn_max_lifetime_seconds must be positive, got %d", f.DBConnMaxLifetimeSeconds)
	}
	if f.DBConnMaxIdleTimeSeconds <= 0 {
		return fmt.Errorf("db_conn_max_idle_time_seconds must be positive, got %d", f.DBConnMaxIdleTimeSeconds)
	}
	if f.RefreshJobRankIntervalMinutes <= 0 {
		return fmt.Errorf("refresh_job_rank_interval_minutes must be positive, got %d", f.RefreshJobRankIntervalMinutes)
	}
	if f.RefreshRetryDagIntervalSeconds <= 0 {
		return fmt.Errorf("refresh_retry_dag_interval_seconds must be positive, got %d", f.RefreshRetryDagIntervalSeconds)
	}
	return nil
}

func (f *Config) Check() {
	f.Init()
	if err := f.ValidateDatabase(); err != nil {
		panic(err)
	}
}

type WorkflowShard struct {
	// InstanceIDPrefix 实例ID前缀
	InstanceIDPrefix string `yaml:"instanceIDPrefix"`
	// Shards 当前分片的总量，启动infomer时使用该值
	Shards int `yaml:"shards"`
	// ScaleDown 表示将要缩容到此分片，创建新的Workflow时使用该值进行分片
	ScaleDown int `yaml:"scaledown"`
}

func (item *WorkflowShard) GetInstanceIDPrefix() string {
	prefix := "workflow-controller-"
	if item.InstanceIDPrefix != "" {
		prefix = item.InstanceIDPrefix
	}

	return prefix
}

func (item *WorkflowShard) GetWorkflowInformerInstanceIDs() []string {
	instanceIDs := []string{""}
	for i := 0; i < item.Shards; i++ {
		instanceIDs = append(instanceIDs, item.InstanceIDPrefix+strconv.Itoa(i))
	}

	return instanceIDs
}

func (item *WorkflowShard) GetWorkflowInstanceID(workflow string) string {
	if item.Shards <= 0 {
		return ""
	}
	shards := item.Shards

	h := fnv.New32a()
	h.Write([]byte(workflow))
	idx := h.Sum32() % uint32(shards)
	return item.InstanceIDPrefix + strconv.Itoa(int(idx))
}

type ArgoConfig struct {
	ArgoUrl                string `yaml:"argo_url"`
	ArgoPath               string `yaml:"argo_path"`
	ArgoHTTP1              bool   `yaml:"argo_http1"`
	ArgoSecure             bool   `yaml:"argo_secure"`
	ArgoInstanceID         string `yaml:"argo_instance_id"`
	ArgoInsecureSkipVerify bool   `yaml:"argo_insecure_skip_verify"`
	ArgoAuth               string `yaml:"argo_auth"`
	// InstanceIDPrefix 自定义instance id前缀
	InstanceIDPrefix string `yaml:"instance_id_prefix"`
	// Shards 当前分片的总量，启动infomer时使用该值
	Shards int `yaml:"shards"`
	// 表示将要缩容到次分片数，创建新的Workflow时使用该值进行分片
	ScaleDown int `yaml:"scaledown"`
}
