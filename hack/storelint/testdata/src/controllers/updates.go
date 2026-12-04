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

package controllers

import (
	"sigs.k8s.io/karpenter/pkg/cluster"
)

// updater Updates the window through its handle, from entries it read with a Get of the same key, or not.
type updater struct {
	windows   *cluster.Windows
	classes   *cluster.Classes
	publisher *cluster.Publisher
}

// sameKey Updates the entry a Get of the same key returned, again from the entry the first Update wrote back.
func (u *updater) sameKey(name string) {
	e, _ := u.windows.Get(name)
	_ = u.windows.Update(name, &e)
	_ = u.windows.Update(name, &e)
	p := &e
	_ = u.windows.Update(name, p)
}

// otherKey Updates an entry it read under another key.
func (u *updater) otherKey(name string) {
	e, _ := u.windows.Get("b")
	_ = u.windows.Update(name, &e) // want `u.windows.Update Updates &e, which it read under the key "b": Update an entry a Get of name returned in the same function`
}

// listed Updates the entries a List returned.
func (u *updater) listed() {
	for name, e := range u.windows.List() {
		_ = u.windows.Update(name, &e) // want `u.windows.Update Updates &e, which it took from a range over a List or an index`
	}
}

// fresh Updates entries it built, the second time from the entry the first Update wrote back.
func (u *updater) fresh() {
	_ = u.windows.Update("a", &cluster.PoolEntry{}) // want `u.windows.Update Updates &cluster.PoolEntry{}, which it built`
	e := cluster.PoolEntry{}
	_ = u.windows.Update("a", &e) // want `u.windows.Update Updates &e, which it built or copied`
	_ = u.windows.Update("a", &e)
}

// outer Updates, in a closure, an entry the function around it read.
func (u *updater) outer() {
	e, _ := u.windows.Get("a")
	_ = func() error {
		return u.windows.Update("a", &e) // want `u.windows.Update Updates &e, which it didn't read in this function`
	}()
}

// handed Updates an entry its caller passed, at a key its caller can't name.
func handed(windows *cluster.Windows, e *cluster.PoolEntry) {
	_ = windows.Update("a", e) // want `windows.Update Updates e, which it was passed: Update an entry a Get of "a" returned in the same function`
}

// record Updates the entry of the pool name its caller read, one level up, in the package.
func (u *updater) record(name string, e *cluster.PoolEntry) { // want record:"updatesEntry"
	e.Intent.Window.Value = 1
	_ = u.windows.Update(name, e)
}

// reconcile passes record the entry it read of the pool, then one a List returned, then one under another key.
func (u *updater) reconcile(name string) {
	e, _ := u.windows.Get(name)
	u.record(name, &e)
	for n, f := range u.windows.List() {
		u.record(n, &f) // want `u.record Updates &f, which it took from a range over a List or an index: Update an entry a Get of n returned`
	}
	u.record("b", &e) // want `u.record Updates &e, which it read under the key name: Update an entry a Get of "b" returned`
}

// published passes Publish the entry it read of the pool ref names, and, the second time, of another pool.
func (u *updater) published(ref, other cluster.Ref) {
	e, _ := u.classes.Get(ref)
	_ = u.publisher.Publish(ref, &e)
	f, _ := u.classes.Get(other)
	_ = u.publisher.Publish(ref, &f) // want `u.publisher.Publish Updates &f, which it read under the key other.Name: Update an entry a Get of ref.Name returned in the same function`
}
