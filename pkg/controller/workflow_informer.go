package controller

import (
	"sync"
	"time"

	"github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned"
	v1alpha1WfInformer "github.com/argoproj/argo-workflows/v3/pkg/client/informers/externalversions/workflow/v1alpha1"
	v1alpha1WfLister "github.com/argoproj/argo-workflows/v3/pkg/client/listers/workflow/v1alpha1"
	"github.com/binbinpeng123/blitz/pkg"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/tools/cache"
)

type WorkflowInformer struct {
	informers map[string]cache.SharedIndexInformer
	indexer   *WorkflowIndexer
}

func NewWorkflowInformer(client versioned.Interface, ns string, resyncPeriod time.Duration, instanceIDs []string) *WorkflowInformer {
	wInformer := &WorkflowInformer{
		informers: make(map[string]cache.SharedIndexInformer),
		indexer:   &WorkflowIndexer{},
	}

	for _, instanceID := range instanceIDs {
		tweakListOptions := InstanceIDTweakListOptions(instanceID)
		informer := v1alpha1WfInformer.NewFilteredWorkflowInformer(client, ns, resyncPeriod, cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		}, tweakListOptions)
		wInformer.informers[instanceID] = informer
		wInformer.indexer.AddInfomerIndexer(instanceID, informer)
	}

	return wInformer
}

func InstanceIDTweakListOptions(instanceID string) func(*metav1.ListOptions) {
	return func(options *metav1.ListOptions) {
		req, _ := labels.NewRequirement(pkg.LabelKeyControllerInstanceID, selection.Equals, []string{instanceID})
		if instanceID == "" {
			req, _ = labels.NewRequirement(pkg.LabelKeyControllerInstanceID, selection.DoesNotExist, []string{instanceID})
		}
		labelSelector := labels.NewSelector().Add(*req)
		options.LabelSelector = labelSelector.String()
	}
}

type WorkflowIndexer struct {
	cache.Indexer
	indexers sync.Map

	wf2InstanceID sync.Map
}

func (wIndexer *WorkflowIndexer) AddInfomerIndexer(key string, informer cache.SharedIndexInformer) {
	informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			key, err := cache.MetaNamespaceKeyFunc(obj)
			if err != nil {
				return
			}
			accessor, err := meta.Accessor(obj)
			if err != nil {
				return
			}
			instanceID := accessor.GetLabels()[pkg.LabelKeyControllerInstanceID]
			wIndexer.wf2InstanceID.Store(key, instanceID)
		},
		DeleteFunc: func(obj interface{}) {
			if objTombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = objTombstone.Obj
			}
			key, err := cache.MetaNamespaceKeyFunc(obj)
			if err != nil {
				return
			}
			wIndexer.wf2InstanceID.Delete(key)
		},
	})
}

func (wInformer *WorkflowInformer) AddEventHandler(handler cache.ResourceEventHandler) {
	for _, informer := range wInformer.informers {
		informer.AddEventHandler(handler)
	}
}

func (wInformer *WorkflowInformer) Start(stopCh <-chan struct{}) {
	for _, informer := range wInformer.informers {
		go informer.Run(stopCh)
	}
}

func (wInformer *WorkflowInformer) HasSynced() bool {
	for _, informer := range wInformer.informers {
		if !informer.HasSynced() {
			return false
		}
	}

	return true
}

func (wInformer *WorkflowInformer) Lister() v1alpha1WfLister.WorkflowLister {
	return v1alpha1WfLister.NewWorkflowLister(wInformer.indexer)
}
