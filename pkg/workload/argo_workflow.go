package workload

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/argoproj/argo-workflows/v3/pkg/apiclient"
	clusterworkflowtmplpkg "github.com/argoproj/argo-workflows/v3/pkg/apiclient/clusterworkflowtemplate"
	workflowpkg "github.com/argoproj/argo-workflows/v3/pkg/apiclient/workflow"
	workflowarchivepkg "github.com/argoproj/argo-workflows/v3/pkg/apiclient/workflowarchive"
	workflowtemplatepkg "github.com/argoproj/argo-workflows/v3/pkg/apiclient/workflowtemplate"
	"github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	argoclientset "github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned"
	"github.com/binbinpeng123/blitz/pkg"
	"github.com/binbinpeng123/blitz/pkg/conf"
	"gitlab.hobot.cc/aidi/slardar/log"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/client-go/rest"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/util/retry"
)

const (
	workflowHasBeenModified = "the object has been modified"
)

type argoServerAPIClientset struct {
	ArchivedWorkflowServiceClient        workflowarchivepkg.ArchivedWorkflowServiceClient
	WorkflowServiceClient                workflowpkg.WorkflowServiceClient
	WorkflowTemplateServiceClient        workflowtemplatepkg.WorkflowTemplateServiceClient
	ClusterWorkflowTemplateServiceClient clusterworkflowtmplpkg.ClusterWorkflowTemplateServiceClient
}

type ArgoWorkflow struct {
	k8s string

	ArgoK8sClient *argoclientset.Clientset
	ServerClient  argoServerAPIClientset

	WorkflowShard conf.WorkflowShard
}

func NewArgoWorkflowCli(k8s, kubeconfig string, c *rest.Config) *ArgoWorkflow {
	var (
		config *rest.Config
		err    error
	)
	// 优先使用传入的config，否则聪kubeconfig中取
	if c != nil {
		config = c
	} else {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			panic(fmt.Errorf("failed to build kubeconfig: %w", err))
		}
	}

	cli, err := argoclientset.NewForConfig(config)
	if err != nil {
		panic(fmt.Errorf("failed to create argo client: %w", err))
	}

	serverClient := newArgoServerAPICli(k8s, kubeconfig)
	archivedWorkflowServiceClient, e := serverClient.NewArchivedWorkflowServiceClient()
	if e != nil {
		panic(e)
	}
	workflowTemplateServiceClient, e := serverClient.NewWorkflowTemplateServiceClient()
	if e != nil {
		panic(e)
	}
	clusterWorkflowTemplateServiceClient, e := serverClient.NewClusterWorkflowTemplateServiceClient()
	if e != nil {
		panic(e)
	}
	argoServerClient := argoServerAPIClientset{
		ArchivedWorkflowServiceClient:        archivedWorkflowServiceClient,
		WorkflowServiceClient:                serverClient.NewWorkflowServiceClient(),
		WorkflowTemplateServiceClient:        workflowTemplateServiceClient,
		ClusterWorkflowTemplateServiceClient: clusterWorkflowTemplateServiceClient,
	}

	return &ArgoWorkflow{
		k8s:           k8s,
		ArgoK8sClient: cli,
		ServerClient:  argoServerClient,
		WorkflowShard: pkg.GetWorkflowShard(k8s),
	}
}

func newArgoServerAPICli(k8s, kubeconfig string) apiclient.Client {
	argoConfig := conf.Conf.WorkflowConfig[k8s]

	opts := apiclient.Opts{
		ArgoServerOpts: apiclient.ArgoServerOpts{
			URL:                argoConfig.ArgoUrl,
			Path:               argoConfig.ArgoPath,
			Secure:             argoConfig.ArgoSecure,
			InsecureSkipVerify: argoConfig.ArgoInsecureSkipVerify,
			HTTP1:              argoConfig.ArgoHTTP1,
		},
		InstanceID: argoConfig.ArgoInstanceID,
		AuthSupplier: func() string {
			return argoConfig.ArgoAuth
		},
		ClientConfigSupplier: func() clientcmd.ClientConfig {
			return &inClusterClientConfig{}
		},
	}
	opts.ClientConfigSupplier = func() clientcmd.ClientConfig {
		return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			&clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeconfig},
			&clientcmd.ConfigOverrides{ClusterInfo: clientcmdapi.Cluster{Server: ""}})
	}

	_, client, err := apiclient.NewClientFromOpts(opts)
	if err != nil {
		panic(err)
	}

	return client
}

func computeArchivedTTL(ctx context.Context, dagId string, finishedAt time.Time) int32 {
	sub := time.Now().Sub(finishedAt)
	log.Get(ctx).Infof("computeArchivedTTL workflow dag_name: %s, sub: %d, finish: %s ", dagId, sub, finishedAt.Format("2006-01-02 15:04:05"))
	return int32(sub.Seconds()) + conf.Conf.ArgoCallBackTimeDuration
}

func (a *ArgoWorkflow) RecallWF(ctx context.Context, dags []string) error {
	if len(dags) == 0 {
		return nil
	}
	var errList []string

	// 获取归档的wf
	for _, dagId := range dags {
		// 当前的argo workflow版本GetArchivedWorkflow只支持uid, 不支持name, 所以需要先通过ListArchivedWorkflows获取uid
		workflowList, err := a.ServerClient.ArchivedWorkflowServiceClient.ListArchivedWorkflows(ctx, &workflowarchivepkg.ListArchivedWorkflowsRequest{Namespace: pkg.DAGNamespace, NamePrefix: dagId})
		if err != nil {
			errList = append(errList, fmt.Sprintf("no archived workflow found %s", dagId))
			continue
		}
		uid := string(workflowList.Items[0].UID)
		log.Get(ctx).Infof("RecallWF workflow dag_id: %s, uid: %s", dagId, uid)
		wf, err := a.ServerClient.ArchivedWorkflowServiceClient.GetArchivedWorkflow(ctx, &workflowarchivepkg.GetArchivedWorkflowRequest{Uid: uid, Namespace: pkg.DAGNamespace})
		if err != nil {
			log.Get(ctx).Errorf("[RecallWF] get archived workflow failed dag_id: %s err: %+v", dagId, err)
			errList = append(errList, err.Error())
			continue
		}

		// 为wf设置ttl
		ttl := computeArchivedTTL(ctx, dagId, wf.Status.FinishedAt.Time)
		wf.Spec.TTLStrategy = &v1alpha1.TTLStrategy{
			SecondsAfterCompletion: &ttl,
		}
		wf.ResourceVersion = ""
		if wf.Labels == nil {
			wf.Labels = make(map[string]string)
		}

		// 为wf设置label，避免重新归档
		wf.Labels[pkg.LabelKeyWorkflowArchivingStatus] = "Archived"
		instanceID := a.WorkflowShard.GetWorkflowInstanceID(wf.Name)
		if instanceID != "" {
			wf.Labels[pkg.LabelKeyControllerInstanceID] = instanceID
		}

		// 重新创建wf
		if _, err = a.ArgoK8sClient.ArgoprojV1alpha1().Workflows(pkg.DAGNamespace).Create(context.TODO(), wf, metav1.CreateOptions{}); apierrors.IsAlreadyExists(err) {
			continue
		}
		if err != nil {
			log.Get(ctx).Errorf("[RecallWF] create workflow dag_id: %s, error: %s", dagId, err.Error())
			errList = append(errList, err.Error())
			continue
		}
	}

	if len(errList) > 0 {
		return fmt.Errorf("recall workflow failed: %s", errList)
	}
	return nil
}

func (a *ArgoWorkflow) clearWFTSStatus(ctx context.Context, dagId string) error {
	patch, _ := json.Marshal(map[string]interface{}{"status": nil})
	_, err := a.ArgoK8sClient.ArgoprojV1alpha1().Workflows(pkg.DAGNamespace).Patch(ctx, dagId, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
	if apierrors.IsNotFound(err) {
		return nil
	}

	return err
}

// PatchStringValue specifies a patch operation for a string.
type PatchStringValue struct {
	Op    string      `json:"op"`
	Path  string      `json:"path"`
	Value interface{} `json:"value"`
}

func (a *ArgoWorkflow) RetryWF(ctx context.Context, dagId string, wf *v1alpha1.Workflow) error {
	if err := a.clearWFTSStatus(ctx, dagId); err != nil {
		log.Get(ctx).Errorf("[RetryWF] Workflow clear status failed dag_id: %s err: %+v", dagId, err)
		return err
	}

	// 历史Workflow可能没有label，按照当前灰度逻辑更新
	hasAsyncTask := strings.Contains(wf.Annotations[pkg.LabelKeyWorkflowRequiredPlugins], pkg.LabelValueWorkflowPluginAsyncTask)
	agentMode := pkg.GetAgentMode(hasAsyncTask)
	if agentMode != wf.Labels[pkg.LabelKeyWorkflowAgentMode] {
		patch, _ := json.Marshal(map[string]interface{}{
			"metadata": map[string]interface{}{
				"labels": map[string]interface{}{
					pkg.LabelKeyWorkflowAgentMode: agentMode,
				},
			},
		})
		_, err := a.ArgoK8sClient.ArgoprojV1alpha1().Workflows(pkg.DAGNamespace).Patch(ctx, dagId, types.MergePatchType, patch, metav1.PatchOptions{})
		if err != nil {
			log.Get(ctx).Errorf("[RetryWF] Workflow patch label failed dag_id: %s err: %+v", dagId, err)
			return err
		}
	}
	err := retry.OnError(retry.DefaultRetry, func(err error) bool {
		s, ok := status.FromError(err)
		return ok && strings.Contains(s.Message(), workflowHasBeenModified)
	}, func() error {
		_, err := a.ServerClient.WorkflowServiceClient.RetryWorkflow(ctx, &workflowpkg.WorkflowRetryRequest{Namespace: pkg.DAGNamespace, Name: dagId})
		log.Get(ctx).Infof("[RetryWF] Workflow retry dag_id: %s err: %+v", dagId, err)
		return err
	})
	if err != nil {
		log.Get(ctx).Errorf("[RetryWF] Workflow retry failed dag_id: %s err: %+v", dagId, err)
		return err
	}

	// reset ttl, if dag is recalled
	bytes, _ := json.Marshal([]PatchStringValue{{Op: "replace", Path: "/spec/ttlStrategy/secondsAfterCompletion", Value: conf.Conf.ArgoWfTTL}})
	_, err = a.ArgoK8sClient.ArgoprojV1alpha1().Workflows(pkg.DAGNamespace).Patch(ctx, dagId, types.MergePatchType, bytes, metav1.PatchOptions{})
	if err != nil {
		log.Get(ctx).Errorf("[RetryWF] Workflow path ttl failed dag_id: %s err: %+v", dagId, err)
		return err
	}

	return nil
}

type inClusterClientConfig struct {
}

func (config *inClusterClientConfig) RawConfig() (clientcmdapi.Config, error) {
	return clientcmdapi.Config{}, nil
}

func (config *inClusterClientConfig) ClientConfig() (*restclient.Config, error) {
	conf, err := restclient.InClusterConfig()
	if err != nil {
		return conf, err
	}
	return conf, nil
}

func (config *inClusterClientConfig) Namespace() (string, bool, error) {
	return "", false, nil
}

func (config *inClusterClientConfig) ConfigAccess() clientcmd.ConfigAccess {
	return nil
}
