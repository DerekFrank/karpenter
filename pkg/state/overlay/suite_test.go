/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package overlay

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	. "sigs.k8s.io/karpenter/pkg/utils/testing"
)

var (
	ctx context.Context
	env *testEnv
)

func TestOverlay(t *testing.T) {
	ctx = TestContextWithLogger(t)
	RegisterFailHandler(Fail)
	RunSpecs(t, "Overlay")
}

var _ = BeforeSuite(func() {
	env = newTestEnv()
})

var _ = AfterSuite(func() {
	Expect(env.Stop()).To(Succeed())
})

const providerIDField = "status.providerID"

type heldInformers struct {
	cache.Informers

	mu       sync.Mutex
	view     map[client.ObjectKey]client.Object
	handlers []toolscache.ResourceEventHandler
	queue    []func()
	informed []string
}

func (h *heldInformers) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.informed = append(h.informed, fmt.Sprintf("%T", obj))
	return &heldInformer{parent: h}, nil
}

type heldInformer struct {
	cache.Informer
	parent *heldInformers
}

func (i *heldInformer) AddEventHandler(handler toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	i.parent.mu.Lock()
	defer i.parent.mu.Unlock()
	i.parent.handlers = append(i.parent.handlers, handler)
	return nil, nil
}

func (i *heldInformer) GetStore() toolscache.Store {
	return heldStore{parent: i.parent}
}

type heldStore struct {
	toolscache.Store
	parent *heldInformers
}

func (s heldStore) GetByKey(key string) (any, bool, error) {
	namespace, name, err := toolscache.SplitMetaNamespaceKey(key)
	if err != nil {
		return nil, false, err
	}
	s.parent.mu.Lock()
	defer s.parent.mu.Unlock()
	obj, ok := s.parent.view[client.ObjectKey{Namespace: namespace, Name: name}]
	return obj, ok, nil
}

func (h *heldInformers) enqueue(obj client.Object, deleted bool) {
	obj = obj.DeepCopyObject().(client.Object)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.queue = append(h.queue, func() {
		key := client.ObjectKeyFromObject(obj)
		h.mu.Lock()
		old, existed := h.view[key]
		switch {
		case deleted:
			delete(h.view, key)
		default:
			h.view[key] = obj
		}
		handlers := slices.Clone(h.handlers)
		h.mu.Unlock()
		for _, handler := range handlers {
			switch {
			case deleted:
				handler.OnDelete(obj)
			case existed:
				handler.OnUpdate(old, obj)
			default:
				handler.OnAdd(obj, false)
			}
		}
	})
}

func (h *heldInformers) release() {
	h.mu.Lock()
	queue := h.queue
	h.queue = nil
	h.mu.Unlock()
	for _, deliver := range queue {
		deliver()
	}
}

func (h *heldInformers) get(key client.ObjectKey, into client.Object) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	obj, ok := h.view[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: fmt.Sprintf("%T", into)}, key.Name)
	}
	reflect.ValueOf(into).Elem().Set(reflect.ValueOf(obj.DeepCopyObject()).Elem())
	return nil
}

var _ = Describe("Overlay", func() {
	var informers *heldInformers
	var overlayClient *Client
	var nodeClaims, pods *overlay
	var nodeClaim *v1.NodeClaim
	var afterCacheRead func()

	BeforeEach(func() {
		informers = &heldInformers{view: map[client.ObjectKey]client.Object{}}
		afterCacheRead = func() {}
		overlaid := func(obj client.Object) bool {
			switch obj.(type) {
			case *v1.NodeClaim, *corev1.Pod:
				return true
			}
			return false
		}
		upstream := interceptor.NewClient(lo.Must(client.NewWithWatch(env.Config, client.Options{Scheme: scheme.Scheme})), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if overlaid(obj) {
					defer afterCacheRead()
					return informers.get(key, obj)
				}
				return c.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				switch list.(type) {
				case *v1.NodeClaimList, *corev1.PodList:
					defer afterCacheRead()
					informers.mu.Lock()
					defer informers.mu.Unlock()
					listOpts := (&client.ListOptions{}).ApplyOptions(opts)
					selector := listOpts.LabelSelector
					if selector == nil {
						selector = labels.Everything()
					}
					var items []runtime.Object
					for _, obj := range informers.view {
						if reflect.TypeOf(list).Elem().Name() != reflect.TypeOf(obj).Elem().Name()+"List" || (listOpts.Namespace != "" && obj.GetNamespace() != listOpts.Namespace) || !selector.Matches(labels.Set(obj.GetLabels())) {
							continue
						}
						if listOpts.FieldSelector != nil && !listOpts.FieldSelector.Empty() {
							value, _ := listOpts.FieldSelector.RequiresExactMatch(providerIDField)
							if nc, ok := obj.(*v1.NodeClaim); !ok || nc.Status.ProviderID != value {
								continue
							}
						}
						items = append(items, obj.DeepCopyObject())
					}
					return meta.SetList(list, items)
				}
				return c.List(ctx, list, opts...)
			},
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if err := c.Create(ctx, obj, opts...); err != nil {
					return err
				}
				informers.enqueue(obj, false)
				return nil
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if err := c.Update(ctx, obj, opts...); err != nil {
					return err
				}
				informers.enqueue(obj, false)
				return nil
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if err := c.Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				informers.enqueue(obj, false)
				return nil
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if err := c.Delete(ctx, obj, opts...); err != nil {
					return err
				}
				remaining := obj.DeepCopyObject().(client.Object)
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), remaining); err != nil {
					informers.enqueue(obj, true)
					return client.IgnoreNotFound(err)
				}
				informers.enqueue(remaining, false)
				return nil
			},
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				informers.enqueue(obj, false)
				return nil
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if err := c.SubResource(subResource).Update(ctx, obj, opts...); err != nil {
					return err
				}
				informers.enqueue(obj, false)
				return nil
			},
		})
		var err error
		overlayClient, err = New(ctx, upstream, informers, &v1.NodeClaim{}, &corev1.Pod{})
		Expect(err).ToNot(HaveOccurred())
		Expect(overlayClient.IndexField(&v1.NodeClaim{}, providerIDField, func(o client.Object) []string { return []string{o.(*v1.NodeClaim).Status.ProviderID} })).To(Succeed())
		nodeClaims, _, err = overlayClient.overlayFor(&v1.NodeClaim{})
		Expect(err).ToNot(HaveOccurred())
		pods, _, err = overlayClient.overlayFor(&corev1.Pod{})
		Expect(err).ToNot(HaveOccurred())

		nodeClaim = newNodeClaim(map[string]string{v1.NodePoolLabelKey: randomName()})
		Expect(overlayClient.Create(ctx, nodeClaim)).To(Succeed())
		informers.release()
		DeferCleanup(func() {
			stored := &v1.NodeClaim{}
			if err := env.Client.Get(ctx, client.ObjectKeyFromObject(nodeClaim), stored); err == nil {
				stored.Finalizers = nil
				_ = env.Client.Update(ctx, stored)
				_ = env.Client.Delete(ctx, stored)
			}
		})
	})

	DescribeTable("reads its own writes before the informer delivers them",
		func(_, _ string, write func(c client.Client, nc *v1.NodeClaim), read func(c client.Client, nc *v1.NodeClaim) *v1.NodeClaim) {
			written := nodeClaim.DeepCopy()
			write(overlayClient, written)
			Expect(nodeClaims.len()).To(Equal(1))
			for _, delivered := range []bool{false, true} {
				if delivered {
					informers.release()
					Expect(nodeClaims.len()).To(Equal(0))
				}
				got := read(overlayClient, written)
				cmp, err := resourceversion.CompareResourceVersion(got.ResourceVersion, written.ResourceVersion)
				Expect(err).ToNot(HaveOccurred())
				Expect(cmp).To(BeNumerically(">=", 0), "delivered: %t, read %s, wrote %s", delivered, got.ResourceVersion, written.ResourceVersion)
			}
		},
		func(write, read string, _, _ any) string { return read + " after " + write },
		Entry(nil, "Patch", "Get", patchNodeClaim, getNodeClaim),
		Entry(nil, "Patch", "List", patchNodeClaim, listNodeClaims),
		Entry(nil, "Update", "Get", updateNodeClaim, getNodeClaim),
		Entry(nil, "Update", "List", updateNodeClaim, listNodeClaims),
		Entry(nil, "status Patch", "Get", patchNodeClaimStatus, getNodeClaim),
		Entry(nil, "status Patch", "List", patchNodeClaimStatus, listNodeClaims),
		Entry(nil, "status Patch", "List by field", patchNodeClaimStatus, listNodeClaimsByProviderID),
		Entry(nil, "status Update", "Get", updateNodeClaimStatus, getNodeClaim),
		Entry(nil, "status Update", "List", updateNodeClaimStatus, listNodeClaims),
		Entry(nil, "status Update", "List by field", updateNodeClaimStatus, listNodeClaimsByProviderID),
	)

	DescribeTable("reads its own write when the informer delivers it between the cache read and the merge",
		func(read func(c client.Client, nc *v1.NodeClaim) *v1.NodeClaim) {
			written := nodeClaim.DeepCopy()
			patchNodeClaim(overlayClient, written)
			afterCacheRead = func() {
				afterCacheRead = func() {}
				informers.release()
			}
			got := read(overlayClient, written)
			Expect(got.ResourceVersion).To(Equal(written.ResourceVersion))
		},
		Entry("Get", getNodeClaim),
		Entry("List", listNodeClaims),
	)
	It("should read an object it created before the informer delivers it", func() {
		created := newNodeClaim(nodeClaim.Labels)
		Expect(overlayClient.Create(ctx, created)).To(Succeed())
		DeferCleanup(func() { _ = env.Client.Delete(ctx, created) })

		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(created), &v1.NodeClaim{})).To(Succeed())
		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, client.MatchingLabels(nodeClaim.Labels))).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", nodeClaim.Name), HaveField("Name", created.Name)))
		informers.release()
		Expect(nodeClaims.len()).To(Equal(0))
	})
	It("should only add an object it wrote to a List by field when the field matches", func() {
		created := newNodeClaim(nodeClaim.Labels)
		Expect(overlayClient.Create(ctx, created)).To(Succeed())
		DeferCleanup(func() { _ = env.Client.Delete(ctx, created) })
		stored := created.DeepCopy()
		created.Status.ProviderID = randomProviderID()
		Expect(overlayClient.Status().Patch(ctx, created, client.MergeFrom(stored))).To(Succeed())

		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, client.MatchingFields{providerIDField: created.Status.ProviderID})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", created.Name)))
		Expect(overlayClient.List(ctx, list, client.MatchingFields{providerIDField: randomProviderID()})).To(Succeed())
		Expect(list.Items).To(BeEmpty())
	})
	It("should hide an object it deleted until the informer delivers the delete", func() {
		pod := newPod("")
		Expect(overlayClient.Create(ctx, pod)).To(Succeed())
		informers.release()

		Expect(overlayClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
		informers.release()
		Expect(pods.len()).To(Equal(0))
		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
	})
	It("should hide an object it deleted while the informer still holds it", func() {
		pod := newPod("")
		Expect(overlayClient.Create(ctx, pod)).To(Succeed())
		informers.release()
		var notified []client.ObjectKey
		source := lo.Must(overlayClient.Source(&corev1.Pod{}))
		source.Subscribe(func(key client.ObjectKey) { notified = append(notified, key) })

		Expect(overlayClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
		Expect(notified).To(ConsistOf(client.ObjectKeyFromObject(pod)), "keys notified once the delete returns")
		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
		list := &corev1.PodList{}
		Expect(overlayClient.List(ctx, list, client.InNamespace("default"))).To(Succeed())
		Expect(list.Items).ToNot(ContainElement(HaveField("Name", pod.Name)))
		_, ok := source.Get(client.ObjectKeyFromObject(pod))
		Expect(ok).To(BeFalse(), "the source's newest version of the deleted pod")

		informers.release()
		Expect(pods.buried()).To(BeFalse(), "a tombstone once the informer delivered the delete")
	})
	It("should read an object a finalizer keeps as terminating once it deletes it", func() {
		stored := nodeClaim.DeepCopy()
		nodeClaim.Finalizers = []string{v1.TerminationFinalizer}
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		informers.release()

		Expect(overlayClient.Delete(ctx, nodeClaim)).To(Succeed())
		for _, delivered := range []bool{false, true} {
			if delivered {
				informers.release()
				Expect(nodeClaims.len()).To(Equal(0))
			}
			got := &v1.NodeClaim{}
			Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(nodeClaim), got)).To(Succeed())
			Expect(got.DeletionTimestamp.IsZero()).To(BeFalse(), "delivered: %t", delivered)
			list := &v1.NodeClaimList{}
			Expect(overlayClient.List(ctx, list, client.MatchingLabels(nodeClaim.Labels))).To(Succeed())
			Expect(list.Items).To(ConsistOf(HaveField("DeletionTimestamp", Not(BeNil()))), "delivered: %t", delivered)
		}
	})
	It("should keep reading an object a finalizer holds as terminating after a second delete of it", func() {
		stored := nodeClaim.DeepCopy()
		nodeClaim.Finalizers = []string{v1.TerminationFinalizer}
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		informers.release()
		Expect(overlayClient.Delete(ctx, nodeClaim)).To(Succeed())
		informers.release()

		// The second delete changes nothing, so the server returns the same resourceVersion.
		Expect(overlayClient.Delete(ctx, nodeClaim)).To(Succeed())
		got := &v1.NodeClaim{}
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(nodeClaim), got)).To(Succeed(), "the object the finalizer holds")
		Expect(got.DeletionTimestamp.IsZero()).To(BeFalse())
		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, client.MatchingLabels(nodeClaim.Labels))).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("DeletionTimestamp", Not(BeNil()))))
	})
	It("should take a stub object's delete outcome and UID from the server's response", func() {
		// A finalizer holds the NodeClaim: the stub's delete records the response, under the NodeClaim's own UID.
		stored := nodeClaim.DeepCopy()
		nodeClaim.Finalizers = []string{v1.TerminationFinalizer}
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		informers.release()
		stub := &v1.NodeClaim{ObjectMeta: metav1.ObjectMeta{Name: nodeClaim.Name}}
		Expect(overlayClient.Delete(ctx, stub)).To(Succeed())
		Expect(stub.UID).To(Equal(nodeClaim.UID), "the stub decoded the response")
		e, ok := nodeClaims.get(client.ObjectKeyFromObject(nodeClaim))
		Expect(ok).To(BeTrue(), "the delete's response recorded")
		Expect(e.obj.GetUID()).To(Equal(nodeClaim.UID))
		Expect(e.obj.GetDeletionTimestamp()).ToNot(BeNil())

		// Nothing holds the pod: the stub's delete hides the pod the informer still holds, by its UID.
		pod := newPod("")
		Expect(overlayClient.Create(ctx, pod)).To(Succeed())
		informers.release()
		Expect(overlayClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}}, client.GracePeriodSeconds(0))).To(Succeed())
		uid, buried := pods.buriedUID(client.ObjectKeyFromObject(pod))
		Expect(buried).To(BeTrue(), "the pod the informer holds is hidden")
		Expect(uid).To(Equal(pod.UID))
		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
		informers.release()
	})
	It("should forget an object it created once it deletes it", func() {
		pod := newPod("")
		Expect(overlayClient.Create(ctx, pod)).To(Succeed())
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})).To(Succeed())

		Expect(overlayClient.Delete(ctx, pod)).To(Succeed())
		Expect(pods.len()).To(Equal(0))
		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
		list := &corev1.PodList{}
		Expect(overlayClient.List(ctx, list, client.InNamespace("default"))).To(Succeed())
		Expect(list.Items).ToNot(ContainElement(HaveField("Name", pod.Name)))
	})
	It("should forget an object it created once a delete of its terminating copy removes it", func() {
		pod := newPod(randomName())
		Expect(overlayClient.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func() { _ = env.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)) })

		Expect(overlayClient.Delete(ctx, pod)).To(Succeed())
		got := &corev1.Pod{}
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), got)).To(Succeed())
		Expect(got.DeletionTimestamp.IsZero()).To(BeFalse())

		Expect(overlayClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
	})
	It("should not add back an object it updated once the informer's store drops it", func() {
		stored := nodeClaim.DeepCopy()
		nodeClaim.Labels["patched"] = "true"
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		Expect(env.Client.Delete(ctx, nodeClaim)).To(Succeed())
		informers.mu.Lock()
		delete(informers.view, client.ObjectKeyFromObject(nodeClaim))
		informers.mu.Unlock()

		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(nodeClaim), &v1.NodeClaim{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, client.MatchingLabels{v1.NodePoolLabelKey: nodeClaim.Labels[v1.NodePoolLabelKey]})).To(Succeed())
		Expect(list.Items).To(BeEmpty())
	})
	It("should add an object it updated into the selector to a List", func() {
		other := newNodeClaim(map[string]string{v1.NodePoolLabelKey: "other"})
		Expect(overlayClient.Create(ctx, other)).To(Succeed())
		DeferCleanup(func() { _ = env.Client.Delete(ctx, other) })
		informers.release()
		stored := other.DeepCopy()
		other.Labels[v1.NodePoolLabelKey] = nodeClaim.Labels[v1.NodePoolLabelKey]
		Expect(overlayClient.Patch(ctx, other, client.MergeFrom(stored))).To(Succeed())

		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, client.MatchingLabels{v1.NodePoolLabelKey: nodeClaim.Labels[v1.NodePoolLabelKey]})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", nodeClaim.Name), HaveField("Name", other.Name)))
	})
	It("should forget an object the informer relists past without ever delivering", func() {
		ghost := newNodeClaim(nodeClaim.Labels)
		Expect(overlayClient.Create(ctx, ghost)).To(Succeed())
		Expect(env.Client.Delete(ctx, ghost)).To(Succeed())
		informers.mu.Lock()
		informers.queue = nil
		informers.mu.Unlock()
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(ghost), &v1.NodeClaim{})).To(Succeed())

		stored := nodeClaim.DeepCopy()
		nodeClaim.Labels["delivered"] = "true"
		Expect(env.Client.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		informers.enqueue(nodeClaim, false)
		informers.release()
		Expect(nodeClaims.len()).To(Equal(0))
		err := overlayClient.Get(ctx, client.ObjectKeyFromObject(ghost), &v1.NodeClaim{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "got %v", err)
		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, client.MatchingLabels{v1.NodePoolLabelKey: nodeClaim.Labels[v1.NodePoolLabelKey]})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", nodeClaim.Name)))
	})
	It("should notify the keys of its writes, the objects its deletes remove, and relisted ghosts", func() {
		var mu sync.Mutex
		var keys []string
		src := lo.Must(overlayClient.Source(&v1.NodeClaim{}))
		stop := src.Subscribe(func(key types.NamespacedName) {
			mu.Lock()
			defer mu.Unlock()
			keys = append(keys, key.Name)
		})
		notified := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(keys)
		}
		patchNodeClaim(overlayClient, nodeClaim)
		Expect(notified()).To(ContainElement(nodeClaim.Name))

		removed := newNodeClaim(nodeClaim.Labels)
		Expect(overlayClient.Create(ctx, removed)).To(Succeed())
		Expect(overlayClient.Delete(ctx, removed)).To(Succeed())
		Expect(lo.Count(notified(), removed.Name)).To(Equal(2), "want the create and the delete")
		_, ok := src.Get(client.ObjectKeyFromObject(removed))
		Expect(ok).To(BeFalse(), "serves an object its delete removed")

		ghost := newNodeClaim(nodeClaim.Labels)
		Expect(overlayClient.Create(ctx, ghost)).To(Succeed())
		Expect(env.Client.Delete(ctx, ghost)).To(Succeed())
		informers.mu.Lock()
		informers.queue = nil
		informers.mu.Unlock()
		stored := nodeClaim.DeepCopy()
		nodeClaim.Labels["delivered"] = "true"
		Expect(env.Client.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		before := lo.Count(notified(), ghost.Name)
		informers.enqueue(nodeClaim, false)
		informers.release()
		Expect(lo.Count(notified(), ghost.Name)).To(Equal(before+1), "want the ghost's key once the informer passes its write")
		_, ok = src.Get(client.ObjectKeyFromObject(ghost))
		Expect(ok).To(BeFalse(), "serves a ghost the informer passed")

		stop()
		count := len(notified())
		patchNodeClaim(overlayClient, nodeClaim)
		Expect(notified()).To(HaveLen(count), "notified once stopped")
	})
	It("should not hold a write response the informer has already delivered", func() {
		stored := nodeClaim.DeepCopy()
		nodeClaim.Labels["value"] = "first"
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		late := nodeClaim.DeepCopy()
		stored = nodeClaim.DeepCopy()
		nodeClaim.Labels["value"] = "second"
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		informers.release()

		Expect(overlayClient.record(late, false)).To(Succeed())
		Expect(nodeClaims.len()).To(Equal(0))
		got := &v1.NodeClaim{}
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(nodeClaim), got)).To(Succeed())
		Expect(got.Labels["value"]).To(Equal("second"))
	})
	It("should serve a newer version written by another writer", func() {
		stored := nodeClaim.DeepCopy()
		nodeClaim.Labels["owner"] = "ours"
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		stored = nodeClaim.DeepCopy()
		nodeClaim.Labels["owner"] = "theirs"
		Expect(env.Client.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		informers.enqueue(nodeClaim, false)
		informers.release()

		got := &v1.NodeClaim{}
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(nodeClaim), got)).To(Succeed())
		Expect(got.Labels["owner"]).To(Equal("theirs"))
	})
	It("should drop an object from a List once its write moves it out of the selector", func() {
		selector := client.MatchingLabels{v1.NodePoolLabelKey: nodeClaim.Labels[v1.NodePoolLabelKey]}
		stored := nodeClaim.DeepCopy()
		nodeClaim.Labels[v1.NodePoolLabelKey] = "other"
		Expect(overlayClient.Patch(ctx, nodeClaim, client.MergeFrom(stored))).To(Succeed())
		list := &v1.NodeClaimList{}
		Expect(overlayClient.List(ctx, list, selector)).To(Succeed())
		Expect(list.Items).To(BeEmpty())
	})
	It("should pass through kinds it doesn't overlay", func() {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: randomName(), Namespace: "default"}}
		Expect(overlayClient.Create(ctx, cm)).To(Succeed())
		DeferCleanup(func() { _ = env.Client.Delete(ctx, cm) })
		Expect(overlayClient.Get(ctx, client.ObjectKeyFromObject(cm), &corev1.ConfigMap{})).To(Succeed())
		Expect(informers.informed).To(ConsistOf("*v1.NodeClaim", "*v1.Pod"))
	})
	It("should overlay a kind Overlay adds after New, and leave a kind it already overlays as it is", func() {
		Expect(overlayClient.Overlay(ctx, &corev1.ConfigMap{}, &v1.NodeClaim{})).To(Succeed())
		Expect(informers.informed).To(ConsistOf("*v1.NodeClaim", "*v1.Pod", "*v1.ConfigMap"))
		again, _, err := overlayClient.overlayFor(&v1.NodeClaim{})
		Expect(err).ToNot(HaveOccurred())
		Expect(again).To(BeIdenticalTo(nodeClaims))

		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: randomName(), Namespace: "default"}}
		Expect(overlayClient.Create(ctx, cm)).To(Succeed())
		DeferCleanup(func() { _ = env.Client.Delete(ctx, cm) })
		configMaps, _, err := overlayClient.overlayFor(&corev1.ConfigMap{})
		Expect(err).ToNot(HaveOccurred())
		Expect(configMaps.len()).To(Equal(1), "want the create held until the informer delivers it")
		src, err := overlayClient.Source(&corev1.ConfigMap{})
		Expect(err).ToNot(HaveOccurred())
		got, ok := src.Get(client.ObjectKeyFromObject(cm))
		Expect(ok).To(BeTrue())
		Expect(got.GetResourceVersion()).To(Equal(cm.ResourceVersion))
	})
})

var patchNodeClaim = func(c client.Client, nc *v1.NodeClaim) {
	stored := nc.DeepCopy()
	nc.Labels["patched"] = "true"
	Expect(c.Patch(ctx, nc, client.MergeFrom(stored))).To(Succeed())
}

var updateNodeClaim = func(c client.Client, nc *v1.NodeClaim) {
	nc.Labels["updated"] = "true"
	Expect(c.Update(ctx, nc)).To(Succeed())
}

var patchNodeClaimStatus = func(c client.Client, nc *v1.NodeClaim) {
	stored := nc.DeepCopy()
	nc.Status.ProviderID = randomProviderID()
	Expect(c.Status().Patch(ctx, nc, client.MergeFrom(stored))).To(Succeed())
}

var updateNodeClaimStatus = func(c client.Client, nc *v1.NodeClaim) {
	nc.Status.ProviderID = randomProviderID()
	Expect(c.Status().Update(ctx, nc)).To(Succeed())
}

var getNodeClaim = func(c client.Client, nc *v1.NodeClaim) *v1.NodeClaim {
	got := &v1.NodeClaim{}
	Expect(c.Get(ctx, client.ObjectKeyFromObject(nc), got)).To(Succeed())
	return got
}

var listNodeClaims = func(c client.Client, nc *v1.NodeClaim) *v1.NodeClaim {
	list := &v1.NodeClaimList{}
	Expect(c.List(ctx, list, client.MatchingLabels{v1.NodePoolLabelKey: nc.Labels[v1.NodePoolLabelKey]})).To(Succeed())
	Expect(list.Items).To(HaveLen(1))
	return &list.Items[0]
}

var listNodeClaimsByProviderID = func(c client.Client, nc *v1.NodeClaim) *v1.NodeClaim {
	list := &v1.NodeClaimList{}
	Expect(c.List(ctx, list, client.MatchingFields{providerIDField: nc.Status.ProviderID})).To(Succeed())
	Expect(list.Items).To(HaveLen(1))
	return &list.Items[0]
}
