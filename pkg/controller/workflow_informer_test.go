package controller

import (
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	wffake "github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned/fake"
	"github.com/binbinpeng123/blitz/pkg"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func TestInstanceIDTweakListOptions(t *testing.T) {
	tests := []struct {
		name       string
		instanceID string
		want       string
	}{
		{
			name:       "unsharded excludes instanceid label",
			instanceID: "",
			want:       "!" + pkg.LabelKeyControllerInstanceID,
		},
		{
			name:       "sharded matches instanceid label",
			instanceID: "workflow-controller-1",
			want:       pkg.LabelKeyControllerInstanceID + "=workflow-controller-1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := &metav1.ListOptions{}
			InstanceIDTweakListOptions(tt.instanceID)(opts)
			if opts.LabelSelector != tt.want {
				t.Fatalf("LabelSelector = %q, want %q", opts.LabelSelector, tt.want)
			}
		})
	}
}

func TestNewWorkflowInformerCreatesOneInformerPerInstanceID(t *testing.T) {
	client := wffake.NewSimpleClientset()
	instanceIDs := []string{"", "workflow-controller-0", "workflow-controller-1"}

	wInformer := NewWorkflowInformer(client, pkg.DAGNamespace, 0, instanceIDs)

	if len(wInformer.informers) != len(instanceIDs) {
		t.Fatalf("got %d informers, want %d", len(wInformer.informers), len(instanceIDs))
	}
	for _, id := range instanceIDs {
		if _, ok := wInformer.informers[id]; !ok {
			t.Fatalf("missing informer for instance id %q", id)
		}
	}
}

func TestWorkflowInformerStartAndHasSynced(t *testing.T) {
	client := wffake.NewSimpleClientset()
	wInformer := NewWorkflowInformer(client, pkg.DAGNamespace, 0, []string{"", "workflow-controller-0"})

	if wInformer.HasSynced() {
		t.Fatal("HasSynced() = true before Start")
	}

	stopCh := make(chan struct{})
	defer close(stopCh)
	wInformer.Start(stopCh)

	deadline := time.Now().Add(5 * time.Second)
	for !wInformer.HasSynced() {
		if time.Now().After(deadline) {
			t.Fatal("informer did not sync within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWorkflowInformerAddEventHandler(t *testing.T) {
	client := wffake.NewSimpleClientset()
	wInformer := NewWorkflowInformer(client, pkg.DAGNamespace, 0, []string{"", "workflow-controller-0"})

	wInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(interface{}) {},
	})
}

// recordingInformer 只记录注册的事件处理器，用于验证 WorkflowIndexer 的映射维护逻辑。
type recordingInformer struct {
	cache.SharedIndexInformer
	handler cache.ResourceEventHandler
}

func (r *recordingInformer) AddEventHandler(handler cache.ResourceEventHandler) (cache.ResourceEventHandlerRegistration, error) {
	r.handler = handler
	return nil, nil
}

func TestWorkflowIndexerTracksInstanceID(t *testing.T) {
	rec := &recordingInformer{}
	indexer := &WorkflowIndexer{}
	indexer.AddInfomerIndexer("workflow-controller-1", rec)

	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: pkg.DAGNamespace,
			Name:      "dag-1",
			Labels:    map[string]string{pkg.LabelKeyControllerInstanceID: "workflow-controller-1"},
		},
	}

	rec.handler.OnAdd(wf, false)
	if got, ok := indexer.wf2InstanceID.Load(pkg.DAGNamespace + "/dag-1"); !ok || got != "workflow-controller-1" {
		t.Fatalf("wf2InstanceID = (%v, %v), want (workflow-controller-1, true)", got, ok)
	}

	rec.handler.OnDelete(cache.DeletedFinalStateUnknown{Key: pkg.DAGNamespace + "/dag-1", Obj: wf})
	if _, ok := indexer.wf2InstanceID.Load(pkg.DAGNamespace + "/dag-1"); ok {
		t.Fatal("wf2InstanceID entry not removed after delete")
	}
}

func TestFilterWF(t *testing.T) {
	ctrl := &Controller{}

	running := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: pkg.DAGNamespace, Name: "running"},
		Status:     wfv1.WorkflowStatus{Phase: wfv1.WorkflowRunning},
	}
	failed := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: pkg.DAGNamespace, Name: "failed"},
		Status:     wfv1.WorkflowStatus{Phase: wfv1.WorkflowFailed},
	}

	tests := []struct {
		name string
		obj  interface{}
		want bool
	}{
		{name: "running workflow is skipped", obj: running, want: false},
		{name: "failed workflow is processed", obj: failed, want: true},
		{name: "non workflow object is skipped", obj: "not-a-workflow", want: false},
		{name: "tombstone with completed workflow is processed", obj: cache.DeletedFinalStateUnknown{Key: pkg.DAGNamespace + "/failed", Obj: failed}, want: true},
		{name: "tombstone with running workflow is skipped", obj: cache.DeletedFinalStateUnknown{Key: pkg.DAGNamespace + "/running", Obj: running}, want: false},
		{name: "tombstone with non workflow is skipped", obj: cache.DeletedFinalStateUnknown{Key: "k", Obj: "not-a-workflow"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ctrl.filterWF(tt.obj); got != tt.want {
				t.Fatalf("filterWF() = %v, want %v", got, tt.want)
			}
		})
	}
}
