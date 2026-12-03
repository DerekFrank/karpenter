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

package cluster_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	opmetrics "github.com/awslabs/operatorpkg/metrics"
	"github.com/awslabs/operatorpkg/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	fakecp "sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	karpentercluster "sigs.k8s.io/karpenter/pkg/cluster"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/metrics"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	karpenterstate "sigs.k8s.io/karpenter/pkg/state"
	"sigs.k8s.io/karpenter/pkg/state/statetest"
	"sigs.k8s.io/karpenter/pkg/test"
)

// siteStats are one call site's conditional intent writes: each RetryOnConflict it ran, by the attempts it took.
type siteStats struct {
	mu        sync.Mutex
	writes    int
	conflicts int
	exhausted int
	attempts  map[int]int
}

func (s *siteStats) observe(attempts int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	s.attempts[attempts]++
	s.conflicts += attempts - 1
	if apierrors.IsConflict(err) {
		s.conflicts++
		s.exhausted++
	}
}

// goroutineID returns the running goroutine's ID, which attributes a RetryOnConflict to the writer that ran it.
func goroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	id, _ := strconv.ParseUint(string(bytes.Fields(buf[:n])[1]), 10, 64)
	return id
}

// BenchmarkIntentConflictsUnderChurn runs every conditional intent writer at once, several goroutines each, while pods,
// NodeClaims and Nodes churn and the clock steps, and reports each call site's conflicts per 1k writes and how many
// attempts its writes took. A write is one RetryOnConflict: a Get, a change and an Update, again on each conflict. The
// drift back-off reset is ResetUndrifted's own sequence, so that it also counts the resets that ran while a NodeClaim
// of the NodePool drifted between the read and the commit, which Drifted, a derived field, doesn't conflict on.
// Run it with a fixed count, as -bench=IntentConflicts -benchtime=2000x, which is each writer's operations.
func BenchmarkIntentConflictsUnderChurn(b *testing.B) {
	const (
		numNodePools   = 10
		numNodes       = 500
		numPendingPods = 2000
		writersPerSite = 4
	)
	clk := clock.NewFakeClock(time.Now())
	srcs := statetest.NewSources()
	ctx := options.ToContext(context.Background(), &options.Options{BatchMaxDuration: 10 * time.Second})
	st := karpentercluster.New(ctx, clk, nil, fakecp.NewCloudProvider(),
		karpentercluster.WithSources(func(obj client.Object) karpenterstate.Newest { return srcs.For(obj) }))
	defer st.Close()
	var rv atomic.Uint64
	version := func(obj client.Object) client.Object {
		obj.SetResourceVersion(strconv.FormatUint(rv.Add(1), 10))
		return obj
	}

	nodePools := make([]*v1.NodePool, numNodePools)
	for i := range nodePools {
		nodePools[i] = test.NodePool(v1.NodePool{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%d", i), UID: types.UID(fmt.Sprintf("pool-uid-%d", i))}})
		srcs.Put(version(nodePools[i]))
	}
	f := newStoreFixture(numNodes, 2)
	for i := range f.nodes {
		srcs.Put(version(f.nodeClaims[i].DeepCopy()), version(f.nodes[i].DeepCopy()))
		for _, pod := range f.pods[i] {
			srcs.Put(version(pod.DeepCopy()))
		}
	}
	pending := make([]*corev1.Pod, numPendingPods)
	for i := range pending {
		pending[i] = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pending-%d", i), Namespace: "default", UID: types.UID(fmt.Sprintf("pending-uid-%d", i))}}
		srcs.Put(version(pending[i].DeepCopy()))
	}

	// sites are the stats of each call site's writes of each field, as "site[field]".
	var sitesMu sync.Mutex
	sites := map[string]*siteStats{}
	var at sync.Map // goroutine ID -> the call site it runs
	defer karpentercluster.ObserveIntentAttempts(func(_, field opmetrics.Value, attempts int, err error) {
		name, ok := at.Load(goroutineID())
		if !ok {
			return
		}
		key := fmt.Sprintf("%s[%s]", name, field.Name)
		sitesMu.Lock()
		s, ok := sites[key]
		if !ok {
			s = &siteStats{attempts: map[int]int{}}
			sites[key] = s
		}
		sitesMu.Unlock()
		s.observe(attempts, err)
	})()
	var resets, racedResets atomic.Int64
	backoff := disruption.NewDriftBackoff(clk, st.NodePoolState, st.DriftBackoffs)
	writers := map[string]func(w, i int){
		"PodScheduling.Ack": func(w, i int) {
			st.PodScheduling.Ack(pending[(w*7919+i)%len(pending)])
		},
		"PodScheduling.MarkDecisions": func(w, i int) {
			pod := pending[(w*7919+i)%len(pending)]
			st.PodScheduling.MarkDecisions(nil, map[string][]*corev1.Pod{"pool-0": {pod}}, nil)
		},
		"PodScheduling.MapToNodeClaims": func(w, i int) {
			pod := pending[(w*7919+i)%len(pending)]
			st.PodScheduling.MapToNodeClaims(map[string][]*corev1.Pod{fmt.Sprintf("nc-%d", i%2): {pod}})
		},
		"Registrations.Record": func(w, i int) {
			_ = st.Registrations.Record(nodePools[(w+i)%numNodePools], 1, karpentercluster.RegistrationOutcome{Registered: i%3 != 0, Reason: "Failed"})
		},
		"DriftBackoff.Fail": func(w, i int) {
			_, _ = backoff.Fail(nodePools[(w+i)%numNodePools], clk.Now())
		},
		"DriftBackoff.ResetUndrifted": func(w, i int) {
			name := nodePools[(w+i)%numNodePools].Name
			_ = karpentercluster.RetryOnConflict(metrics.NodePoolIntentStore, metrics.DriftBackoffIntentField, func() error {
				e, ok := st.NodePoolState.Get(name)
				if !ok || e.Intent.DriftBackoff.Value.Level == 0 || e.Derived.Drifted != 0 {
					return nil
				}
				read := e.Derived.Drifted
				e.Intent.DriftBackoff = karpenterstate.Intended[karpentercluster.DriftBackoff]{}
				if err := st.DriftBackoffs.Update(name, &e); err != nil {
					return err
				}
				resets.Add(1)
				if e.Derived.Drifted != read {
					racedResets.Add(1)
				}
				return nil
			})
		},
		"Deletion.Mark/Unmark": func(w, i int) {
			name := f.nodeClaims[(w*31+i)%numNodes].Name
			if i%2 == 0 {
				_ = st.Deletion.Mark(name)
			} else {
				_ = st.Deletion.Unmark(name)
			}
		},
		"Nomination.Nominate": func(w, i int) {
			_ = st.Nomination.Nominate(ctx, f.nodeClaims[(w*31+i)%numNodes].Name)
		},
	}

	// Churn: pending pods' conditions, NodeClaims drifting and undrifting, Nodes' conditions, and the clock, which lapses
	// nominations and drift back-off windows.
	var stop atomic.Bool
	var churn sync.WaitGroup
	churn.Go(func() {
		for i := 0; !stop.Load(); i++ {
			pod := pending[i%len(pending)].DeepCopy()
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, LastProbeTime: metav1.NewTime(time.Unix(int64(i), 0))}}
			srcs.Put(version(pod))
		}
	})
	churn.Go(func() {
		for i := 0; !stop.Load(); i++ {
			nc := f.nodeClaims[i%numNodes].DeepCopy()
			if i%2 == 0 {
				nc.Status.Conditions = append(nc.Status.Conditions, status.Condition{Type: v1.ConditionTypeDrifted, Status: metav1.ConditionTrue})
			}
			srcs.Put(version(nc))
		}
	})
	churn.Go(func() {
		for i := 0; !stop.Load(); i++ {
			node := f.nodes[i%numNodes].DeepCopy()
			node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastHeartbeatTime: metav1.NewTime(time.Unix(int64(i), 0))}}
			srcs.Put(version(node))
		}
	})
	churn.Go(func() {
		for !stop.Load() {
			clk.Step(time.Second)
			time.Sleep(100 * time.Microsecond)
		}
	})

	b.ResetTimer()
	var wg sync.WaitGroup
	for name, write := range writers {
		for w := range writersPerSite {
			wg.Go(func() {
				at.Store(goroutineID(), name)
				for i := range b.N {
					write(w, i)
				}
			})
		}
	}
	wg.Wait()
	b.StopTimer()
	stop.Store(true)
	churn.Wait()

	// report prints the run that measured, not the one that sized it.
	report := func(format string, args ...any) {
		if b.N > 1 {
			fmt.Printf(format+"\n", args...)
		}
	}
	names := make([]string, 0, len(sites))
	for name := range sites {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		s := sites[name]
		var dist []string
		for _, n := range slices.Sorted(func(yield func(int) bool) {
			for n := range s.attempts {
				if !yield(n) {
					return
				}
			}
		}) {
			dist = append(dist, fmt.Sprintf("%d:%d", n, s.attempts[n]))
		}
		report("%-32s writes=%-7d conflicts=%-6d per1k=%-8.3f exhausted=%d attempts{%s}", name, s.writes, s.conflicts,
			1000*float64(s.conflicts)/float64(max(s.writes, 1)), s.exhausted, strings.Join(dist, " "))
		b.ReportMetric(1000*float64(s.conflicts)/float64(max(s.writes, 1)), strings.ReplaceAll(name, ".", "_")+"-conflicts/1k")
	}
	report("undrifted resets=%d, of which a NodeClaim drifted between the read and the commit=%d", resets.Load(), racedResets.Load())
}
