# State

Karpenter keeps the cluster in stores. A store is a map from a key to an
entry, and an entry describes one object:

```go
type Entry[O, D any] struct {
    Object  O // what the entry is about
    Derived D // fields computed from other stores, and the holds among them
}
```

| | Object | Derived |
|---|---|---|
| What | an API object, or a Go type Karpenter or the provider defines | values computed from other stores: a NodePool's NodeClaim usage, the pod requests on a Node; and what Karpenter decided and is still doing, held on them: a node marked for deletion, a nomination |
| Written by | the informer and the overlay; a feed; nothing, for an entry of a key alone | `DeriveFrom`s, and the holds `Reserve`, `Set` and `SetAt` make on them |
| Consistency | an entry reads as one version | each field may lag the object and other stores, and converges; each has a version that moves when a commit changes it |

A decision that completes with one write, such as a NodeClaim's
`karpenter.sh/disrupted` taint, is a fact: it's written to the object, and
the overlay serves it as soon as the write returns. A decision that takes a
while to come true, and that other decisions count meanwhile, is a hold: a
provisional contribution in `Derived`, in place of the one its object will make.
See [Holds](#holds). A record of a decision that nothing admits against, such
as the buffer pods a scheduling pass placed, is the object of a plain
`NewStore` store, fed by its one writer's handle. See [Handles](#handles).

## Layout

- **`pkg/state`** holds the primitives, which know no object kinds: `Entry`
  (`Entry.Equal`), `Store` and `Reader` (`NewObjectStore`, `NewStore`, with
  `WithClock`, `WithEqual` and `WithFilter`), `DeriveFrom` (`Derivation`,
  `Contribution`, `KeysOf`) of a `Tile` (`TileOf`, `EntryTile`, `ObjectTile` and
  `Object`, `SemanticTileOf` and `Semantic`, `Equaler`), the field versions
  (`Field`, `FieldOf`, `VersionOf`, `Versioned` and `Derivation.Version`), the
  shared contributions `Count`, `Sum` and `Value`, and `Keyed`, one source's key
  of a persistent `Map` field, `NewIndex` and `NewOrderedIndex` (`Index`),
  `Derivation.Reserve`, `ReserveEach`, `Set`, `SetAt` and `Release` (`Hold`,
  `OnExpire`, `Conflict`), `HeldField`, and the sources `Reader.Source`,
  `Requires` and `Wake`. The shared contribution to a `corev1.ResourceList` field is
  `resources.Resources`, in `pkg/utils/resources`, so `pkg/state` knows no
  resource lists.
- **`pkg/state/statetest`** checks a `Contribution`'s laws in tests, holds
  `Objects`, fake informers a test fills in place of the API server's watches,
  under a real overlay client, and `Notified`, which follows a store's `Source`
  for a spec that counts or checks its changes.
- **`pkg/state/overlay`** holds `overlay.Client`, the read-after-write client:
  its reads include its own writes before the informer delivers them.
- **`pkg/cluster/<kind>`** holds one kind's store, built from those
  primitives: its entry types, its derived fields and the `DeriveFrom`s that
  compute them, its indexes and its handles. Inside a subpackage, names
  drop the kind the package name carries: `Store` (the kind's store, its
  `Reader` embedded, which `State.Register` adds as a manager runnable),
  `Entry`, `Derived`, `Index[V]`, `Reader` and `New`. Each holds its kind's
  hydrators too, the controllers that fill its store and write nothing to the
  API server. The subpackages
  are `pvc` (`Store`, the PVCs' resolved `Driver`s, and `Controller`, the
  `persistentvolumeclaim.driver` controller that resolves and feeds them), `pod` (`Store`, with
  `ByNode`, `ByNamespacedNode` and `ByDaemonSet`, `Derived`, its `Volumes`, the
  drivers of the PVCs it mounts (`MountedClaims`), from `DeriveVolumes`, its
  `Scheduling`, what the provisioner decided about the pod (`SchedulingFields`),
  a held-only field the `Scheduling` handle writes with `SetAt`, read with
  `SchedulingOf` and indexed by `BySimulatedNodeClaim`, and its `Progress`, a
  held-only field of what the pod metrics have seen of it, which their
  `Progresses` handle writes; `DaemonSetPod` and `BoundTo`),
  `csinode` (`Store`), `daemonset` (`Store`, the
  DaemonSets the provisioner counts as daemon overhead, each one's `Latest` pod,
  and its `Templates` tile), `node` (`Store` with
  `Unmanaged`, `Objects`, `RepairMatches`, `RepairSource` and `ForPodsWithAntiAffinity`, `Derived`, its
  `Usage` from the pods bound to the Node and its CSINode's drivers, its
  `DaemonOverhead` from each DaemonSet whose `Template` schedules to it,
  `Tracked`, `Unmanaged`, `OwnerNodeClaim` and `OwnerReference`, `NewIndex`,
  for a builder whose index is on the Nodes, and `health.go`: `Counts`, the
  node health counts, and `Unhealthy`, which a node health builder returns),
  `nodeclass` (`Store`, an object store per kind of NodeClass the provider
  supports, with `Kind`, `Published`, `FeedStatusOf` and `ProgressOf`, and the
  `Feed` and `Evaluations` handles of each NodeClass's published and evaluated
  generations), `instancetype` (`Store`, the instance type and offering stores
  and their reads, `CapacityOverlays` and `PriceOverlays`, the NodeOverlay
  adjustments `DeriveOverlays` carries onto their entries, the `Publisher`
  handle, and `Controller`, the `nodeclass.instancetypes` feed that publishes
  through it), `nodeclaim` (`Store`, the managed nodes, with `ByProviderID` and
  `ByNodePool`, `Entry`, `Derived` with `Linked`, each NodeClaim's `Cost` priced
  onto its own entry and its instance types, the `Marks`, `Nomination` and
  `BufferPods` handles, `Registered`, `InFlight` and `Nominated`, `NodeKey` and
  `NodeView` in `nodeview.go`, and `DisruptionInputs` and `DisruptionSource`),
  `nodepool` (`Store`, `Derived`, split by concern into `disruption.go` (the
  disruption budget counts), `driftbackoff.go` (`DriftBackoffs`, the held-only
  drift back-off and window), `members.go` (`LaunchedNodes` and
  `UnlaunchedNodeClaims`), `registration.go` (`Derived.Registration`, the
  held-only launch outcomes the `Registrations` handle writes with `SetAt`, and
  `RegistrationHealth`), `reservation.go` (the node count, replica,
  replacement and resource reservations) and `deletion.go` (the `Deletion`
  handle, which takes a NodePool's disruption budget and marks the NodeClaim
  through `nodeclaim.Marks`), `Derived.NodeHealth` and the builder
  `DeriveLegacyNodeHealth`), `nodeoverlay` (`Store`, each NodeOverlay's
  `Validation` held on its entry, the `Adjustments` handle of their
  adjustments, and `Controller`, the `nodeoverlay.controller` evaluation that
  validates them and publishes both), `capacityquota` (`Store`, the enforced
  quota derived onto each one's entry, their Derives from the NodeClaim and
  Node stores, which hold for NodeClaims about to be created, and `Reserve`,
  which returns a `Refusal`) and `clusterwide` (the synthetic `TheCluster`
  entry and its cluster-wide `Derived` values, with the builder
  `DeriveNodeHealth`). `pkg/cluster/internal/holds` holds
  `ClaimsExpiredTotal`, the counter of the holds that expire, which each Derive
  that holds counts through `OnExpire`, and the limit checks the holds share;
  `pkg/cluster/internal/once` guards the builders a controller calls once.
  See [The instance type layout](#the-instance-type-layout).
  `pkg/cluster/prediction` and `pkg/cluster/virtualpods` hold the prediction
  store and the CapacityBuffer virtual pods, and `pkg/cluster/repair` the
  repair policy matcher. They import each
  other in one direction, `pvc`, then `pod`, whose `Volumes` read the PVCs' drivers, then `csinode` and
  `daemonset`, then `node`, `nodeclass`, `instancetype`, `nodeclaim` and
  `nodepool`, then `nodeoverlay`, whose evaluation reads the NodePools, and
  `capacityquota`, then `clusterwide`, and never `pkg/cluster`.
- **`pkg/cluster`** wires them into `State` in `state.go`, and holds no kind of
  its own.
- **`cluster.State`** holds every store's Reader, the indexes on them and the
  handles. `cluster.New` builds it once, where the operator is wired
  (`kwok/main.go`), and passes it to `controllers.NewControllers`, which gives
  each controller the Readers it reads and the handles it writes: the
  disruption queue gets `Deletion`, the provisioner gets `Nomination`,
  `BufferPods` and `PodScheduling` (a `pod.Scheduling`), the NodeOverlay
  evaluation (`pkg/cluster/nodeoverlay`) gets `Adjustments`, and the instance
  type feed (`pkg/cluster/instancetype`) gets `InstanceTypePublisher`.
  The quota status controller (`pkg/controllers/capacityquota`), which
  `NewControllers` adds with the CapacityQuota feature gate, reads
  `CapacityQuotas` and writes only the CapacityQuotas' status, through the
  client; the NodeOverlay status controller (`pkg/controllers/nodeoverlay`),
  which it adds with the NodeOverlay feature gate, reads each NodeOverlay's
  `Validation` from `NodeOverlays` and writes only the NodeOverlays' status.
  `State.Close` stops the stores once the manager stops. See
  [Startup](#startup).
- **No store exists outside `pkg/cluster` and its subpackages.** A controller builds no store,
  `DeriveFrom`, index, handle or hold of its own. A field whose value needs a
  controller's policy is built by a `pkg/cluster` builder the controller calls
  from its `Register` with that policy, such as legacy repair's
  `Cluster.DeriveNodeHealth(nodes, unhealthy)`; while no controller calls it,
  the field reads zero.
- **Nothing in `pkg/cluster` writes to the API server.** A controller that
  writes an object's status from what a store derives, such as the
  CapacityQuota and NodeOverlay status controllers, lives in
  `pkg/controllers`.
- **Imports point one way:** controllers import `pkg/cluster` and its
  subpackages, which import `pkg/state`; `pkg/cluster` imports its
  subpackages, which import each other in their one order and never
  `pkg/cluster`. depguard (`.golangci.yaml`) enforces it. `hack/storelint`, run
  by `make verify`, enforces the rules in [Lint](#lint).

## Stores

There are two kinds of store. They differ only in where the object comes from:

| Store | Made with | Object | Written by |
|---|---|---|---|
| object store | `NewObjectStore[K, S, D](from, opts...)`, with `WithFilter(func(S) bool)` and `WithClock(clk)` | the newest version of each object of kind `S` that `from` holds, keyed by its name for a `string` `K`, and by its namespaced name for a `types.NamespacedName` `K`; any other `K` panics | `from`: the overlay client's `*overlay.Source` for the kind, or nil for a kind the client doesn't overlay, which holds nothing and is synced; in a `pkg/state` primitive spec, a benchmark or the scheduling properties harness, the overlay is `statetest.Objects`' |
| store | `NewStore[K, O, D](opts...)`, with `WithClock(clk)` and `WithEqual(func(a, b O) bool)` | a Go type a feed reports, or the zero `O` for an entry that exists only by its contributions | `Feed`, and `DeriveFrom`s, whose contributions, holds among them, keep an entry |

- **An entry exists while it has an object, or, in a `NewStore` store, a
  contribution.** An object store's entry drops when the informer deletes the
  object, or a new UID replaces it under the same name. A `NewStore` store's
  entry exists while a feed reports its object or a `DeriveFrom` or a hold
  contributes to it, and drops once neither does. An entry of a key alone,
  such as the `Cluster{}` entry, has the zero object, so its store's `O` is `struct{}` and its readers read its key.
- **Holds drop with their target entry.** A new object under an old name
  starts with no holds. See [Holds](#holds).
- **`Derived` waits for its object.** Contributions to a key whose entry
  doesn't exist, such as the pods bound to a Node the store hasn't seen yet,
  are kept, and the entry has them once its object arrives. `Get` returns
  them with `false`; `List` and `Source` see only entries that exist.
- **A `NewStore` object is a plain Go type**, such as `pvc.Driver`, and
  never a `client.Object`: `NewStore` of a `client.Object` panics at
  construction, since an API object's store is an object store, so a
  `NewStore` object never reaches the API server.
- **A store's entries never change once stored.** A reader takes no lock and
  can keep what `Get` and `List` return. Every write takes the store's one
  lock, and notifies once the lock is released.
- **A `DeriveFrom` commits only from its source's current entry.** It computes a
  contribution from a source entry without a lock, and commits it only if that
  entry is still the source store's current one, by pointer, recomputing
  otherwise: a removed source has no current entry, so a recompute from before
  the removal is refused and retried.
- **An object store applies the newest version of an object on each
  notification.** On every key its source notifies, from an informer event, a
  write or a delete, it reads that object's newest version and commits it, or
  drops the entry once it's gone, then reads again and repeats until what it
  read is what it committed, so a read from before a removal can't commit after
  it. `overlay.Source` returns the newer of the cache's object and the client's
  own write, and hides an object the client deleted until the informer's store
  drops it. A `Delete` decides from the server's response: a response being
  deleted with finalizers or a grace period remains in storage, and is recorded
  as the client's write; any other outcome removed the object, which is hidden
  by the UID of the object deleted, the response's or, for a stub object naming
  only the key, the newest version's. A newer resourceVersion wins, within
  one UID and across UIDs under one name. A removed UID is kept in the store's `gone` set while the source
  still holds it, so a stale read of it loses.
- **Every kind a store follows is overlaid**, so notifications come only from
  the overlay, after it has updated. `cluster.Kinds` lists them, and the
  operator overlays them. An object store holds the informer's own objects, or
  the overlay's copy of a write until the informer delivers its own.
- **A store holds every object of its kind.** A `DeriveFrom`'s zero key does the
  filtering, as the cost Derive does for NodeClaims without the labels that
  price them. `WithFilter` is for a kind whose readers would all have to
  filter, or whose objects cost memory to hold, measured first: the NodeClaim
  store holds only the NodeClaims of the cloud provider's node classes.
- **An object store is a manager runnable.** `Start` waits for its source to
  sync, then applies every key the source holds. A store whose source has
  synced when it's built applies them then. `Start` of a `NewStore` store
  panics: it has no source.
- **A feed upserts one entry with `Feed(key, obj)`.** `Feed` with the zero
  object drops the object, and the entry with it unless something contributes
  to it. An object equal to the one held, by `WithEqual`'s func or else
  `reflect.DeepEqual`, writes and notifies nothing: an `O` whose values
  reflection mustn't walk, such as one holding `scheduling.Requirements`, whose
  `String` caches itself, takes `WithEqual`. `Feed` of an object store panics:
  its source feeds it.
- **`Reader`** is a store's read-only handle: `Get`, `List`, `Synced` and
  `Source`, a controller's one way to follow a store. `pkg/cluster` exports
  Readers. See [Reading](#reading) and [Reacting](#reacting).
- **`Synced`** is true once an object store's source has synced and it has
  applied every key the source held then, and every `DeriveFrom` into a store has
  applied its source. A `NewStore` store no `DeriveFrom` writes is synced from the
  start.
- **`Source` is the only way to follow a store.** A store notifies each
  change, `Change{Key, Old, New, Existed, Exists}`, once its lock is released,
  to what follows it inside `pkg/state`: the `DeriveFrom`s from it and each
  `Source` a controller starts. The subscription under them is unexported. A
  controller wakes on a `Source`, and a record about an object is a held-only
  field of its entry (`HeldField`), which goes with the entry, so nothing
  drops it: a writer that read-modify-writes one under concurrent writers sets
  it at the version it read (`SetAt`). A spec outside `pkg/state` that counts
  or checks a store's changes follows its `Source` with `statetest.Notified`
  and reads the entry each request names, or a `Wake` of it for a store keyed
  by neither a name nor a `types.NamespacedName`.
- **`Close`** stops what keeps a store current or holds a timer on it, and
  everything that follows it: an object store stops following its source, each
  `DeriveFrom` into the store stops following its source, after which the holds
  against it don't expire, and the store's expiry timer stops. It drops every
  subscriber, so each `DeriveFrom` from the store and each `Source` a
  controller started sees no change from it again, wherever it was built, and
  a `Source` started on a closed store sees none. The entries stay as they were.
  It's idempotent. `cluster.State.Close` closes every store `cluster.New`
  built.
- **Only a change of a key's entry makes the `DeriveFrom`s from a store recompute
  it**: a value never reads another store, so nothing else moves it. See
  [Keeping values pure](#keeping-values-pure).

### Index

- **`state.NewIndex(store, values)`** returns an `*Index` of a store's
  entries by the values `values(k, entry)` returns, of any comparable type,
  such as the pods by the Node they're bound to:
  `byNode := state.NewIndex(pods, func(k, e) []string {...})`.
  `values` runs under the store's lock on every change of an entry, so it's
  pure and cheap, like a contribution; a value it returns twice indexes the
  key once.
- **Only entries that exist are indexed.** An entry that stops existing leaves
  every value, and `Derived` waiting for its object is not indexed. `NewIndex`
  indexes the entries a store already holds before it returns.
- **Matching a field is the index's `List`.** `idx.List(v, opts...)` returns
  the entries indexed under `v`, in no particular order, where the client
  would take `client.MatchingFields`: `cluster.PodsByNode.List(name)` is the
  pods bound to the Node `name`. It reads `v`'s keys without a lock, as each
  value's keys are replaced, never changed, on a write, then `Get`s each, so
  it skips a key whose entry has since gone. It takes the options a Reader's
  `List` takes, and copies each object as it does. An entry that changed
  since the keys were read may no longer return `v`, so a reader re-checks
  it.
- **An ordered index lists in key order.** `NewOrderedIndex(store, values,
  cmp)` keeps each value's keys ordered by `cmp` as they're written, at the
  cost of an unordered index's write, so a reader that wants an order, such as
  `InstanceTypes` reading a NodeClass's instance types by name on every pass,
  doesn't sort on each read.
- **An index of a Tile maps only a changed tile.** `NewIndexFrom(store, tile,
  values)` is `NewIndex` whose `values(k, t)` sees only the entry's tile, and
  runs only when that tile isn't `Equal` to the one its values were last
  computed from, as a `DeriveFrom` recomputes: a write that leaves it, such as
  a `DeriveFrom`'s write of the entry's `Derived` or a status patch, compares the
  tile and computes nothing. It keeps each entry's tile until the entry stops
  existing. The NodeClaims' index by launch option is one, of what decides
  them (`launchOptionsInputs`), so the 600 contributions of a NodeClaim's
  instance types, each a write of its entry, map its options once, not 600
  times.
- **An index relates many objects to one key.** `pkg/cluster` exports its
  indexes on `cluster.State` as `<Store>By<Thing>`:
  `NodeClaimsByProviderID` (the providerID is never a key), `NodesByProviderID` (`nodeclaimutils.NodeForNodeClaimFrom`, which finds every Node with a NodeClaim's providerID, linked or not), `PodsByNode` (`pod.BoundTo`), `PodsByNamespacedNode` (the scheduler's topology groups), `PodsByDaemonSet`
  (`pod.DaemonSetPod` picks a DaemonSet's newest pod from it) and
  `PodsBySimulatedNodeClaim`. An index only `pkg/cluster` reads stays
  unexported: `NodePools.LaunchedNodes` and `UnlaunchedNodeClaims` read the
  NodeClaim store's index by NodePool, `InstanceTypes` its index of the
  instance types by NodeClass, `node.Store.Unmanaged` the Node store's
  index of unmanaged Nodes, and `node.Unhealthy.Source` the Node store's index
  of unhealthy Nodes by the counts they count toward, so a change of a
  NodePool's counts, or the cluster's, enqueues those unhealthy Nodes without
  listing every Node.
- **Index by a value that holds few keys where you can**, such as a PVC or a
  NodeClaim. A value's keys are a slice up to 64 keys, which a write that moves
  a key into or out of it copies, and a persistent `Map` beyond, which a write
  copies O(log n) of, so a value many keys share, such as an instance type
  every NodeClaim in flight could launch as, costs each write O(log n) rather
  than the size of the value. The `Map` holds the order each key was added in,
  and the first `List` of each version of it flattens its keys to a slice in
  that order, which later `List`s of the version share, so a `List` reads the
  entries in the order the store wrote them, as a slice's does: in hash order
  it would visit them at random in memory, which costs a `List` that copies
  100 pods 70% more. An ordered index (`NewOrderedIndex`) keeps every value's keys in a
  slice, in order, so its writes cost the size of the value. Where a reader
  reads a finer value anyway, index by it, as `PodsByNamespacedNode` indexes
  the bound pods by namespace and Node, and a topology group reads its
  namespaces Node by Node.

## Writers

Each part of an entry has one kind of writer:

- **`Object`**: the informer and the overlay, for object stores; the feed, for
  `NewStore` stores.
- **`Derived`**: `DeriveFrom`s, and the holds `Reserve` and `Set` make through
  them, and nothing else. A `DeriveFrom`'s target is written only by its `DeriveFrom`s.

Data Karpenter reads with I/O lives in its own store, keyed by its own
object, and drops with that object: a CSINode in the CSINode object store, a
PVC's resolved driver in the `pvc.Store`, which the PVC driver controller
resolves, the I/O outside `pkg/cluster`, and feeds (`pvc.Store.Feed`, and
`pvc.Store.Drop` once the PVC is gone). A `DeriveFrom` carries it to the stores that
use it.

## DeriveFrom

`DeriveFrom(tile, to, key, value, field, opts...)` keeps one field of `to`'s
`Derived` fields up to date from the tiles of a store's entries: each entry
contributes `value(k, t)`, of its tile `t`, to the field `field` points to in
the `Derived` fields of each key `key(k, t)` returns in `to`. `field` is a
`func(*D) *F`: `func(f *nodepool.Derived) *int { return &f.Drifted }`. The tile is
the part of the source entry the key and value read (see [Tiles](#tiles)):
`state.ObjectTile(store)` for the object alone, a `TileOf` for less, and
`state.EntryTile(store)` for the whole entry, whose `Derived` fields carry what
the source needs of other stores.

**One field per `DeriveFrom`.** `field` returns the address of one field of the
`Derived` fields it's given, never the fields themselves: each field has its
own `DeriveFrom`, so each recomputes, compares and ends holds on its own, and
one that reads only the object is a `DeriveFrom` of `state.ObjectTile` though
another field of the same source isn't. A single cluster-wide value is a named field of
`clusterwide.Derived`, on the `Cluster{}` entry, and never a store of its own. Values one
contribution computes together stay one struct field, such as
`nodeclaim.Derived.Linked`, `node.Derived.Usage` and `nodepool.Derived.NodeHealth`.
The contribution is a type `C` that implements
`state.Contribution[F, C]`, over the field's type `F`, not the whole `Derived`:

- `Update(field, prev)` returns the field with the receiver contributing in
  place of `prev`, the zero `C` when the source is new to the key. The zero
  receiver takes `prev` out: the library removes a contribution `c` with
  `zero.Update(field, c)`.
- `Equal(other)` reports whether `Update` would leave the field the same
  holding the receiver or `other`, so that a recompute that changed nothing
  costs a comparison and no write. A false equal loses an update; a false
  unequal only costs a write. Both methods are required.

**`key` returns one key or a set of keys** (`state.KeysOf`): a
`func(K1, T) K2`, or a `func(K1, T) []K2`, whose keys count once each
however often it returns them. A single key is a set of one, and the zero key
the empty set, such as a NodeClaim counting against every CapacityQuota that
selects it.

**`DeriveFrom` dispatches every change to `Update`:**

- a source new to a key gets `next.Update(field, zero)`;
- a changed contribution to the same key gets `next.Update(field, prev)`;
- an equal contribution gets nothing: no write and no notification.
  Contributions compare with their `Equal`;
- a source that moves gets `zero.Update(field, prev)` at the old key, then
  `next.Update(field, zero)` at the new one;
- a source that is gone, or whose key is zero, gets `zero.Update(field, prev)`
  at its old key;
- keyed by a set, a key in both the old and the new set gets
  `next.Update(field, prev)`, one only in the old `zero.Update(field, prev)`,
  and one only in the new `next.Update(field, zero)`, all committed once under
  the target's lock, so a subscriber sees every key of the recompute changed.
  The contribution laws are those of one key.

**The zero key contributes to nothing**, such as a NodeClaim being deleted,
which stops counting against its NodePool. A singleton entry keys by a
non-zero value, as `clusterwide.TheCluster` does.

`DeriveFrom` applies its source's entries before it returns, so one made after
its source filled sees everything. `Remove` takes back
everything the `Derivation` contributed and leaves nothing behind in its
target, for a `DeriveFrom` whose configuration is replaced.

**A `DeriveFrom` whose key and value read only the source's object is of
`state.ObjectTile(store)`**, such as a Node's NodePool label: it recomputes
only when the object changes, so a change of the entry's `Derived`, such as a
pod binding to the Node, costs a comparison. The source's object type is
comparable, as a pointer to an API object is.

**A `DeriveFrom` whose key or value reads the entry's `Derived` fields is of
`state.EntryTile(store)`**, the whole entry, which a `DeriveFrom` doesn't
compare: it recomputes the source on every change and touch, as an entry moves
on nearly every change, and keeping a committed record to compare with cost
more on the cluster benchmarks than the recomputes it saves. Every derived
field still names the tile it reads, and one that reads less takes a narrower
tile. `Entry.Equal`, the same object as the store applied it and every
`Derived` field at the same version (see [Versions](#versions)), compares two
entries without comparing any object or field.

### Tiles

A **Tile** is the part of one store's entries that a reader depends on:
`state.TileOf(store, fn)`, whose `fn(k, entry)` returns a `T` with an
`Equal(T) bool`. It's tied to its store by type. A sketch, of pods onto their
Node's usage, reading the sizes of the PVCs they mount, which a `DeriveFrom` of
the PVCs carries onto each pod's own entry:

```go
type podTile struct {                                    // what the key and the contribution read of a pod
	Node  string
	Sizes state.Map[types.NamespacedName, volumeSize]    // carried by the PVCs' DeriveFrom onto the pod
}
func (p podTile) Equal(o podTile) bool { return p.Node == o.Node && p.Sizes.Equal(o.Sizes, volumeSize.Equal) }

pods := state.TileOf(podStore, func(_ types.NamespacedName, e pod.Entry) podTile { ... })
state.DeriveFrom(pods, nodes,
	func(_ types.NamespacedName, p podTile) string { return p.Node }, // key, of the source tile
	func(_ types.NamespacedName, p podTile) volumeUsage {             // contribution, of the source tile
		var u volumeUsage
		for _, size := range p.Sizes.All() {
			u.size += int64(size)
		}
		return u
	},
	usageField)
```

`DeriveFrom(source, to, key, contribution, field, opts...)` takes the Tile of
the source store that its key and contribution read; `opts` is `OnExpire`.

- **`key(k, tile)` and `contribution(k, tile)` see only the source tile**:
  `key` is a `state.KeysOf`, one key, a set or a `GenericSelector`.
  Everything the `DeriveFrom` commits follows from the tile.
- **A tile reads no other store.** What a source needs of another store's
  entries a `DeriveFrom` of that store carries onto the source's own entry,
  keyed by a `GenericSelector` of the sources that read it, as the PVCs'
  sizes above, so the other store's change reaches the source as a change of
  its own entry, one hop later. A relation of a source to entries it can't
  name is a `GenericSelector` from the other side, as each DaemonSet
  contributes to the Nodes it schedules to.
- **A source change runs the source tile.** A change of an entry that existed
  and still does, whose tile before and after is equal, is skipped from the
  change alone, as an `ObjectTile` skips one that leaves the object as it was. Any
  other compares the tile of the slot it reads with the one the committed
  contribution was computed from, without a lock: an equal one runs no key and
  no contribution, commits nothing and notifies no one. A commit is refused
  unless the source's slot is still the one it read, and a commit rechecks the
  slot once it has stored what it compared against, so a change that compared
  against the record before it is applied again. The committed record is the
  source's slot itself, so a commit allocates nothing. An unequal tile
  recomputes the key and contribution and commits them, comparing the
  contribution with its own `Equal`. A sweep's touch, which changes nothing,
  is compared with the committed record rather than skipped from the change
  alone, so the sweep has applied its key by the time the store reports synced,
  even while the change that moved the tile is still being notified on another
  goroutine.
- **`state.ObjectTile(store)` is the Tile that is the object**,
  `state.Object[O]`, compared by identity, so a change of the entry's
  `Derived`, or a touch a sweep makes, is equal.
- **`state.EntryTile(store)` is the Tile that is the whole entry**, which a
  `DeriveFrom` recomputes on every change and touch without comparing.
- **Holds are a `Derivation`'s.** `DeriveFrom` returns a `*Derivation`, so
  `Reserve`, `ReserveEach`, `Set`, `SetAt`, `Release` and `Remove` take it, a
  hold's value being a contribution `C`. A source that holds a hold skips the tile
  comparison and commits on every change, so the hold ends when its real
  contribution covers it or its object goes.
- **`Set(source, keys, value, ttl, admit) (refused, ok)` holds a held-only
  field**, one no source's real contribution covers, such as a NodePool's drift
  back-off: it admits and holds as `Reserve` does, all or none, but returns no
  `Hold`. What it holds ends by `Release(source)`, at its TTL (never, for a TTL
  that isn't positive), or with the source object, a new UID, or the target
  entry. It's bound to the source object `Set` sees, never a later one: what's
  `Set` for a source that doesn't exist ends once an object appears for it, so
  a value written about an object never outlives it, nor passes to one
  recreated under its key ("Hold Set should end with the source object it was
  Set for, never passing to one that appears or replaces it"). A `Reserve` for
  a source that doesn't exist yet binds to the first object that appears,
  since it's for an object on its way. A `Set` replaces what the source holds,
  and one of an equal value to the same keys only extends its TTL, notifying
  nothing. It's not a `Reserve*`, since there's no `Hold` for storelint's hold
  check to follow: its writer ends it by its source, so values that replace
  each other need no handles.
- **`HeldField(store, field)` is a held-only field of a store's own entries**:
  a `DeriveFrom` of the store onto itself that no entry contributes to, which
  only a `Set` under the entry's own key sets. It's where a record about an
  object lives, such as a NodePool's drift back-off, what the pod metrics have
  seen of a pod (`pod.Derived.Progress`), or a NodeClass's published,
  attempted and evaluated generations: it goes with the entry, or once another
  UID replaces the object, with no subscriber, mutex or UID check of its
  writer's, and reads as the zero value. Its tile is the object's UID, so a
  change of the object, or of the entry's other `Derived` fields, recomputes
  nothing. Each `Set` is one write: a writer whose next value reads the
  current one is the field's one writer, serialized per key, such as a
  reconcile of the object, or it reads the field with its version and writes
  it with `SetAt`.
- **`SetAt(version, source, keys, value, ttl, admit) (refused, ok, err)` is a
  read-modify-write of a held field**: `Set` of a value the caller computed
  from the field as it read it, at `version`, the field's version in the entry
  it read (`Derivation.Version(e)`). If the field's version in the entry of any
  of `keys` has moved since, the write is rejected with a `*state.Conflict`,
  holding nothing. `SetAt` doesn't retry: the caller rereads and decides. The
  `pod.Scheduling` handle rereads and recomputes, so of two decisions that race
  to set a pod's `DecidedAt`, the loser rereads, sees it set, and doesn't
  observe the decision latency again; `Registrations.Record` rereads and
  appends again, a bounded number of times, so no outcome is lost.

### Versions

Every `Derived` field has a version, which the store stamps on the commit that
changes it, whoever wrote it: a `DeriveFrom`'s contribution, or a `Reserve`,
`Set`, `SetAt` or `Release`. Every write of a field goes through the store, so
the version is exact.

- **A field's version moves exactly when a commit changes it.** A contribution
  `Equal` to the one before writes nothing, so it moves nothing; a commit
  that writes a comparable field moves it only if the field isn't `==` to the
  one before; one that writes any other field, a map or a slice, moves it. A
  write of the entry's object, or of its other fields, leaves it. A field
  within a struct field, such as `node.Derived.Usage.CSIDrivers`, is a field
  of its own: a write of it moves its version, not the struct's.
- **A version never repeats within its store**, even across the entry going
  and coming back: the store's one counter gives each object it applies, and
  each field a commit changes, the next. A field no commit has changed reads
  version 0.
- **Read one with `state.VersionOf(e, state.FieldOf(field))`**, or
  `Derivation.Version(e)` for the field a `Derivation` writes. A read
  allocates nothing. A Tile that reads a `Derived` field reads it as a
  `state.Versioned[F]{Version, Value}`, `state.VersionedOf(field, e)`,
  compared by version alone, so it moves exactly when the field's version
  does, without comparing the field. A `state.Field[D, F]` is a handle on one
  field, from `FieldOf` or `FieldAt(slot, name, ptr)`, with `Slot`, `Name`
  and `Get`.
- **The versions live beside `Derived`, in the entry**, an unexported slice
  indexed by each field's slot, shared and never changed as `Derived` is, so a
  read of one is an index, and a commit that changes one copies the slice. A
  slot is per `Derived` type, not per store: a field takes the next slot of its
  type the first time a `DeriveFrom`, a `HeldField` or a `FieldOf` names it,
  told apart from the type's other fields by the address its field func
  returns in one probe value, with no reflection. A generated field handle can
  supply the slot instead. The `Derived` types don't change.

### GenericSelector

A **GenericSelector** is a source's reference to target entries resolved
through the target store's indexes, for a relation decided by a predicate
rather than by a key, such as a DaemonSet's Nodes:
`Resolve(Lookup[K]) iter.Seq[K]`, `Terms() []Term` and `Equal`. A
`DeriveFrom`'s key may return one, `func(K1, T) GenericSelector[K2]`; a nil
selector contributes nothing. A key
or a key set stays the fast path, with no registry.

- **A `Term{Index, Value}`** is one value of one index of the target store:
  `IndexTerm(idx, v)` and `AnyTerm(idx)` of an `Index`, `KeyTerm(store, k)` of
  the store's own map (k while its entry exists), and a `LabelIndex`'s
  `LabelKeyTerm`, `LabelTerm` and `EveryTerm`.
- **The selector resolves at commit**, under the target's lock, and the
  Derivation registers the source on its Terms (`Term → sources`). A source
  whose selector stays `Equal` keeps its keys; one that changes resolves anew,
  and its old and new keys are dispatched as a set key's are.
- **A target write that moves an entry into or out of a Term** re-resolves the
  sources registered on it, in the same commit as the write, so a new target
  is counted the moment it's stored. A `KeyMatcher` (`Matches(l, key)`)
  re-checks the written key alone, O(1) per source; any other selector resolves
  anew.
- **A write builds the Terms of only the indexes a selector registers on.**
  The store counts the Terms its selector Derives register, by index, so a
  write that moves an entry under an index no selector reads, such as a pod
  binding to a Node, touches nothing and allocates no Terms.
- **A `Containing` source's record shares its index's keys.** Its keys are
  the index's own set under its value, never changed once stored, and a touch
  takes the index's set as of the write, moving the contribution at the written
  key alone, so an instance type every NodeClaim in flight could launch as
  holds its NodeClaims once, in its index, not again in each source's record.
- **Constructors:** `Exact(k)` (no Terms; its contribution waits for an entry,
  as a key's does), `Tiered(tiers...)` (the first tier holding a key wins;
  every tier registered), `Containing(idx, v)` (the reverse lookup: entries
  whose values in idx include v) and `MatchingLabels(labelIndex, filter,
  selectors...)` (ORed `labels.Selector`s through a `LabelIndex`'s postings, an
  In value's key=value Term, any other requirement's key Term, `EveryTerm` for
  one an entry without its keys may match, and a `LabelFilter`'s own Terms and
  post-filter, such as tolerations against taints).
- **`NewLabelIndex(store, labelsOf)`** keeps postings only for the label keys
  a registered selector references, built on the first reference and dropped
  with the last.
- **A hold follows its source's selector**: a source edit or a target write
  that changes what a held source resolves to moves the hold from the keys it
  leaves to those it joins, without admitting it again. A hold for a source
  not yet in its store keeps the keys `Reserve` was given until the source
  appears, when its selector takes over.

### Shared contributions

A field is written through a shared contribution wherever one fits, so a
contribution's arithmetic is written and tested once:

| Contribution | Field | `Update(f, prev)` | The zero receiver, removing `prev` |
|---|---|---|---|
| `state.Count` | `int`, a sum of counts | `f + n - prev` | `f - prev` |
| `state.Sum` | `float64`, a sum | `f + (x - prev)` | `f - prev` |
| `state.Value[V]` | `V`, a join's value | `V` | the zero `V` |
| `resources.Resources` | `corev1.ResourceList`, a sum | `f` plus the receiver less `prev`, in a new list, without the resources it zeroes and nil once all are; `f` itself when the two are equal | `f` less `prev`, the same way |

- **A `Count` or a `Sum` counts into one field from many sources**, such as
  `cluster.go`'s unlaunched NodeClaims, each a `state.Count(1)` into
  `clusterwide.Derived.UnlaunchedNodeClaims`.
- **A `Value` keeps the laws only while each key has at most one
  contributor.** It's for a join, such as a Node onto the entry of the
  NodeClaim it names, or a CSINode's drivers onto its Node's entry: a second
  source contributing to the same key overwrites the first, and the first to
  leave zeroes what the other still contributes. Never fold many sources into
  one key with it. A `Value` compares with `V`'s own `Equal` when `V` has
  one, as `cluster.LinkedNode` does, comparing its Node and usage
  maps by reference rather than walking them, and with `reflect.DeepEqual`
  otherwise. A `V` that reads the same but compares unequal, such as a
  quantity in another form, costs a write.
- **`resources.Resources`** is `corev1.ResourceList` as a contribution, in
  `pkg/utils/resources`, with `Equal` by quantity. Its fields stay
  `corev1.ResourceList`; a value converts with `resources.Resources(list)`.

### Writing a contribution

- **A contribution to one field is a shared contribution**, such as
  `state.Count` into `clusterwide.Derived.UnlaunchedNodeClaims`, or
  `resources.Resources` into a CapacityQuota's `Used`, and needs no type of
  its own.
- **A contribution to a struct field is a named type over its struct**, such
  as `podContribution` over `node.Usage`, `nodeClaimDisruptionCount` over
  `nodepool.Disruption` or `nodeCount` over `node.Counts`, which its `DeriveFrom`'s
  `field` names. Its `Update` writes each field of the struct through a
  shared contribution: `f.Requests = p.requests.Update(f.Requests,
  prev.requests)`, so its zero value removes `prev` part by part. A
  contribution can carry what isn't in its field for its `Covers`:
  `nodeClaimUsage` carries whether a NodeClaim's capacity counts, and whether
  it's deleting, beside the usage it writes. It stays
  small, since `DeriveFrom` keeps one per source in a
  map, which holds a record over 128 bytes in an allocation of its own:
  `podContribution` keeps flags it turns into a `state.Count` as it writes
  them.
- **A custom fold is kept only where no shared contribution fits**, with the
  reason in its comment: a pod's host ports, volumes and anti-affinity pods,
  folded in by the pod's key or its PVCs.
- **`Update` is correct on a zero receiver.** A contribution carries only its
  value; the `DeriveFrom`'s `key` supplies the key it counts at. Whatever `Update`
  needs to take `prev`'s part out stays in the contribution's value and is
  read from `prev`, never from the receiver or the `DeriveFrom`'s source key:
  `podContribution` holds its pod, and takes `prev`'s host ports and
  anti-affinity pod out by `prev`'s pod's key and puts the receiver's in by
  its own.
- **Every contribution satisfies the laws:** `zero.Update(field, zero)` is
  `field`; `zero.Update(c.Update(field, zero), c)` is `field` again; and
  `c.Update(field, prev)` equals `c.Update(zero.Update(field, prev), zero)`.
  `statetest.ExpectContribution` checks all three, running the zero `Update`
  on every contribution it's given, which catches one that reads its own
  fields as the receiver, or `ExpectContributionWith` for fields that
  `equality.Semantic` can't compare.
  The shared contributions are checked once, in `pkg/state` and
  `pkg/utils/resources`; a named contribution is checked in its package over
  its field's type.
- **A sample is chosen at read time from an index**, such as a DaemonSet's
  newest pod for a NodePool's daemon overhead (`pod.DaemonSetPod` over
  `PodsByDaemonSet`), rather than kept in a field, which would have to choose
  it again whenever it leaves, unless a field that depends on history fits:
  `daemonset.Latest` keeps a DaemonSet's newest pod, which a newer pod
  replaces and whose deletion keeps it until one arrives, so each Update is
  O(1). It breaks the recount law, so its doc comment says so, and its own law
  spec stands in place of the recount.
- **A contribution returns a new field and leaves the one it gets intact.** It
  copies a map or slice before changing it, as `resources.Resources` copies
  its list once. `Update` runs under the target's lock, so it never blocks and
  never does I/O.
- **Every contribution implements `Equal`**: one of comparable fields compares
  with `==`, and one holding maps or quantities compares its fields with
  theirs (`resources.Resources.Equal`), so an unchanged contribution costs a
  comparison and nothing else.
- **Fields are small, and none is a collection that grows with the cluster.**
  A map or slice field carries a `// bounded: <what bounds it>` comment, such
  as "pods per node". To relate many objects to one key, index them by it with
  `NewIndex`, as the NodeClaim store's index by NodePool does for
  `NodePools.LaunchedNodes`.
- **A join is a `DeriveFrom` of a `Value` onto an entry.** The Node a NodeClaim's
  owner reference links, by the NodeClaim's name and UID, with its usage, is the
  NodeClaim entry's `Derived.Linked`, a `state.Value[LinkedNode]` contributed
  from the Node store.
- **Every derived field has a reader.** A field with no reader is deleted with
  its `DeriveFrom`. A `DeriveFrom` computes a field a reader reads; waking a controller
  on part of an entry is a narrowed `Source`'s job.

### Keeping values pure

`key`, `value` and `field` run on whatever goroutine changed the source, with no
request behind them.

- **They read the source entry**, and configuration captured at construction,
  such as the options in the context `cluster.New` takes, which decide a pod's
  disruption cost.
- **A value that depends on another store's entries** reads them from its
  own entry, where a `DeriveFrom` from that store, keyed by a selector that resolves
  to the sources that read it, carries them. A pod's volume usage reads its
  PVCs' drivers from its own `Derived.Volumes`, which `pod.Store.DeriveVolumes`
  carries from the `pvc.Store` to the pods whose mounted claims contain each
  PVC (`Containing`), one hop before the pod's usage reaches its Node. A
  NodeClaim's limits and cost read its own `InstanceTypes` (a `Keyed` `Map` of
  the `LaunchOption`s its launch options name), `PricedInstanceType`,
  `PriceOverlays` and `NodeClassEvaluated`, which `deriveInstanceTypes` carries
  from the instance type, offering and NodeClass stores, each through one
  index of the NodeClaims; each field's value `Equal` stops a republish that
  moves nothing it reads, such as a new price on an in-flight NodeClaim's
  options, from writing it. The cost reads no NodePool: an overlay's condition
  is on the NodePool's name and template labels, which the NodeClaim carries
  as labels from its creation. A value
  that reads what another store contributes to its own entry needs nothing more: a NodeClaim's contribution to its
  NodePool's disruption counts reads its own entry's `Derived.Linked.Node`, so the
  Node's change reaches it as a change of the NodeClaim's entry.
- **A key that depends on another store's entries** is a `GenericSelector`,
  which the commit resolves under the target's lock, and a target write that
  moves a `Term` it registered re-resolves, in the same commit, as the
  CapacityQuota Derives' `quotaSelector` does with each quota's enforced
  selector.

## Handles

```go
hold, ok := s.Deletion.Reserve(name, ttl, allows) // the node's disruption, held against its NodePool's budget
ok = hold.Mark(true)                              // its deletion mark, a hold on the NodeClaim's Derived.Deleting
s.BufferPods.Replace(counts)                      // the buffer pod counts, a plain store's objects, fed
```

What Karpenter decided and is still doing is either a hold or a plain store's
object, and each has a handle, a type in `pkg/cluster` that its one writer
holds. A controller without the handle can't write it.

- **A decision other decisions count, or that a reader admits against, is a
  hold** on a field of the entry it's about: a self-derived field its object
  covers, such as a NodeClaim's `Deleting`, or a held-only field nothing else
  sets, such as a NodeClaim's `Nominations` or a NodePool's `DriftBackoff` and
  `DriftWindow`. Its `admit` checks, under the target's lock, what the decision
  depends on, as `DriftBackoffs` admits a write only while what it was computed
  from is still held, so of two writers deciding from the same read only one
  holds. See [Holds](#holds).
- **A record nothing admits against is a held-only field of the entry it's
  about** (`HeldField`), which its handle `Set`s and `Release`s, so it goes
  with the entry, and a pod or NodeClass recreated under the name never reads
  its predecessor's. A writer `Set`s values that read no other field, or is
  the field's one writer per key: values with different writers, or that a
  writer writes apart, go in different fields, as a NodeClass's `Published`,
  `Attempted` and `OverlaysEvaluated` do. A record whose writers
  read-modify-write it concurrently reads it with its version and writes it
  with `SetAt`, with no mutex and no subscriber: a pod's `Scheduling`, whose
  `DecidedAt` the provisioner's pass and disruption's simulation both set once,
  observing the decision latency once, and a NodePool's `Registration`, to
  which concurrent NodeClaim registrations each append an outcome.
- **The handles and their writers:**
  - `Deletion` (`Reserve`, then `DisruptionHold.Mark` and `Release`) for the
    disruption queue: a node's disruption held against its NodePool's budget,
    and its deletion mark, a hold on `Derived.Deleting`.
  - `Nomination` (`Nominate`) for the provisioner: a `Set` on
    `Derived.Nominations` per pod a pass placed on the node.
  - `DriftBackoffs` (`Arm`, `Record`, `Reset`) for disruption: `Set`s on the
    NodePool's `DriftBackoff` and `DriftWindow`, each admitted only while what
    it was computed from is still held, a compare-and-swap. It embeds the
    NodePool Reader, so disruption reads and writes through the one handle.
  - `BufferPods` (`Replace`) for the provisioner: a plain store of each
    NodeClaim's buffer pod count, replaced whole by each pass.
  - `pod.Scheduling` (`Ack`, `MarkDecisions`, `MapToNodeClaims`) for the
    provisioner and the pod controller that acks the pods it triggers it for:
    `SetAt`s on each pod's `Derived.Scheduling`, rereading on a `Conflict`.
  - `Registrations` (`Record`) for the NodeClaim lifecycle controller: `SetAt`s
    on each NodePool's `Registration`, its launch outcomes, rereading and
    appending again on a `Conflict`, which the registration health controller
    reads to set `NodeRegistrationHealthy`.
  - `Adjustments` (`Publish`) for the NodeOverlay evaluation: the overlays'
    adjustments, plain stores, and a `Set` on each NodeClass's
    `OverlaysEvaluated`, the published generation it matched them against.
  - `InstanceTypePublisher` (`Publish`, `Attempt`, `Drop`) for the instance
    type feed: the instance type and offering stores, and `Set`s on each
    NodeClass's `Published`, admitted only while the NodeClass is the version
    the feed read, and `Attempted`.
  - `pod.Progresses` (`Record`) for the pod metrics: a `Set` on each pod's
    `Derived.Progress`, which the zero `Progress` releases.
- **A write for an entry the store doesn't hold writes nothing**, since a
  decision about an object the store doesn't hold would outlive it: a hold's
  `admit` refuses it, and its handle skips it, or returns `NotFound`, as
  `Registrations.Record` does.

## Holds

A hold is a provisional contribution a `Derivation` counts for a source in
place of its real one, for a decision whose object will record it, such as a
NodeClaim about to be created against its NodePool's limits, so a decision
counts what is already on its way. Each source's record in a `Derivation` is a
slot: its real record and an optional hold. The field counts the hold while
there is one, and the real record otherwise, so the field moves from one to the
other in one commit: never both, never neither. Admission and the handoff
happen under the target store's one lock.

```go
reservations := r.nodePools.ReserveReplicas(np.Name, replicas, nodeLimit) // admits atomically, holds counted
nct.Name = reservations[0].NodeClaimName                                    // the NodeClaim is named before it's created
```

- **`Derivation.Reserve(source, keys, value, ttl, replacing, admit)`** holds
  `value(real, exists)` as `source`'s contribution to every one of `keys`, all or
  none: one key for a `DeriveFrom` keyed by one, a set for one keyed by a set.
  `admit(key, e)` sees each key's entry with the hold counted in `e.Derived`:
  the source's current contribution and what `replacing` contribute, each
  credited once, taken out, and `value` put in. A refusal holds nothing, leaves a
  hold the source had as it was, and returns the key that refused. `admit` reads
  the entry's object too, under the lock; it's pure, cheap and never blocks.
  `ReserveEach` reserves for each source an iterator yields, under one hold of
  the lock, until one is refused, for a decision for several objects at once,
  such as a static NodePool's replicas.
- **A source is named before its object exists.** A NodeClaim's name is chosen
  on the client (`cluster.NodeClaimName`, `<nodepool>-<5 random>`, the shape
  `generateName` gives), so the hold is for the source it will be; a create
  that returns `AlreadyExists` releases its holds and fails.
- **`Contribution.Covers(provisional)`** says whether a real record counts what
  the hold counted, so the commit that counts it ends the hold. The shared
  contributions cover once the real one contributes anything: a `Count` or a
  `Sum` that isn't zero, a `Value` that isn't the zero `V`, and
  `resources.Resources` once it counts a capacity, a resource besides
  `resources.Node`. A field whose holds need more has its own type:
  `nodeClaimUsage` covers once the NodeClaim counts a capacity or is deleting,
  and `nodeClaimCount` always. A real record that doesn't cover the hold
  changes nothing the field counts.
- **A real record counts what its hold counted, as soon as it can,** so the
  commit that counts the object ends the hold. A NodeClaim counts against its
  NodePool's `Usage` and its CapacityQuotas' `Used` its launch capacity
  (`launchCapacity`): its `status.capacity` once it has launched, and before
  then the largest capacity among the instance types its requirements name,
  its own entry's `LaunchCapacity`, which is what its hold holds, so it covers
  the hold once it's computed. A self-`DeriveFrom` computes it from the
  NodeClaim's `InstanceTypes`, labels and requirements, once per change of
  that tile, so a status patch computes none, and `Usage` and `Used` share it.
  It's nil, so the NodeClaim counts its `resources.Node` alone and its hold
  holds, while its `InstanceTypes` don't hold every instance type it names,
  which their count tells, so only the write that completes them computes the
  largest.
- **A source whose real record already covers `value`** is counted already, so
  `Reserve` holds nothing and succeeds with an empty `Hold`.
- **A `Reserve` for a source that holds replaces its hold**, all or none, as
  one move of the field. One that holds what the hold holds, to the same keys,
  only moves its expiry, and writes and notifies nothing. The hold it replaced
  is ended, so its stale `Release` does nothing.
- **Every hold ends**, at the first of: its source's real record covering it;
  `Release`, for a write that definitely failed (an ambiguous failure leaves it
  to expire); its TTL (`ReservationTTL`) on the store's clock, a deadline in
  the store's expiry heap, counted by `OnExpire`
  (`karpenter_cluster_state_claims_expired_total`); the source object it's for
  going, or another UID replacing it, the object being the one the source held
  at `Reserve`, or the first to appear for a source that didn't exist yet; and
  a target entry's object going, which ends the hold on that key, and the hold
  once it holds no key. A TTL that isn't positive never expires, nor does any
  hold once its `Derivation` stops. `Remove` ends every hold. `Release` is
  idempotent, and safe on a nil or empty `Hold`.
- **A store expires holds on its clock** (`state.WithClock`): one timer per
  store fires at the head of its expiry heap. An expiry ends the hold and
  notifies the entry. A hold that ends or is replaced drops its deadline, and
  `Close` stops the timer.
- **A suite steps its fake clock to expire holds.** The timer fires through the
  clock's `AfterFunc`, which a fake clock runs in the `Step` that passes it, so
  once `Step` returns, the holds due have expired and their notifications have
  run. A fake clock runs an `AfterFunc` under its own lock, so nothing calls the
  clock under a store's lock, and the timer re-arms at the next deadline after
  it fires on a goroutine: a spec that steps past one deadline and then another
  waits for the clock to hold the re-armed timer before the second `Step`.
- **Cluster state's timers wait on the clock it was given.** A spec that waits
  for the code under test to block on a shared fake clock gives that code a
  `test.NewClockView(env.Clock)` and waits on the view's `HasWaiters`, which
  counts only the code's own waiters, not cluster state's expiry timers on the
  same clock.
- **A held-only field has one lifetime: values that end at different times go
  in different fields**, such as a NodePool's drift back-off level, held until
  it's reset so that the next failure escalates, and its window, held until its
  end.
- **A field a decision admits against counts holds; one that's published
  doesn't.** A NodePool's `Usage` and `NodeClaims` count holds, and its
  `StatusUsage` and `CreatedNodeClaims` are `DeriveFrom`s of the NodeClaims'
  object tile that hold nothing, which
  `status.resources` and the controllers that act on existing NodeClaims read:
  `StatusUsage` counts each NodeClaim's `status.capacity` alone. A
  CapacityQuota's `Used` counts holds, and its `Counted` counts each
  NodeClaim's and Node's `status.capacity` alone, so the scheduler spends in
  advance what's held and what in-flight NodeClaims could launch with
  (`Held`, `QuotaHeld`), and each existing node itself.
- **A hold travels with its work**, such as `scheduling.NodeClaim.Reservation`
  on the NodeClaim a command creates. Every path that drops the work before its
  write releases it.
- **Fields an `admit` reads share an entry.** Fields share a store only when a
  consumer, an `admit` above all, needs them consistent.
- **All-or-nothing across keys is one `Reserve`**, such as a NodeClaim's hold
  against every CapacityQuota it may match. Holds in different stores, such as
  a NodePool's and its CapacityQuotas', are reserved one store at a time, and a
  refusal releases what the others hold, as `Provisioner.ReserveLimits` does.
- **A `DeriveFrom` whose configuration is another store's entries reads them**,
  and is built once with the shared stores. CapacityQuotas are one `DeriveFrom`
  from the NodeClaim store, of the tile its quotas read (`quotaInputs`: the
  NodeClaim, its Node and that Node's requirements, and its launch capacity,
  so a pod binding to its Node recomputes nothing), and one `DeriveFrom` of the
  Node store's `EntryTile` into `Used`, and two more into `Counted`, keyed by a `GenericSelector` of the quotas whose
  enforced selector selects the source, whose one `Term` is the CapacityQuota
  store's index of enforced quotas. The enforced quota is a derived field of
  the CapacityQuota's own entry, from its spec; a change of it re-checks every
  source against that quota in the commit that writes it (see the quota text
  in [The node layout](#the-node-layout)). Holds outlive a quota's change of
  limits, and follow its change of selector with their NodeClaim's own: the
  NodeClaim they hold for is still coming.

## Reading

```go
np, ok := s.NodePools.Get(name)  // an Entry; the NodePool is a deep copy
np.Object.Spec.Limits
np.Derived.Usage                     // fields derived about it, shared
kubeClient.Status().Patch(ctx, np.Object, client.MergeFrom(stored))

for _, nc := range s.NodeClaims.List(client.UnsafeDisableDeepCopy) { // the store's own objects, read-only
    cluster.ViewOfNodeClaim(nc).Allocatable()
}
```

- **A `Reader` returns entries.** `Get(key, opts...)` returns the `Entry` and
  whether it exists; `List(opts...)` returns every entry that exists, as an
  `iter.Seq2` of key and entry.
- **`Get` and `List` deep-copy the object**, so a caller can change and write
  it: with its `DeepCopy`, as every API object has; a synthetic object without
  one is a value or never changed by its readers, and is returned as is.
  `client.UnsafeDisableDeepCopy` returns the store's own object instead, for a
  hot read that only reads, such as a metrics scrape, a scheduling snapshot or
  a disruption candidate list. `Derived` is never copied: it's shared and
  never changes.
- **Options are controller-runtime's.** A `List` takes exactly
  `client.UnsafeDisableDeepCopy` and a label selector (`client.MatchingLabels`,
  `client.MatchingLabelsSelector`), a scan, on a store of `metav1.Object`s; a
  `Get` takes only `client.UnsafeDisableDeepCopy`. Any other option panics,
  naming it, including `client.MatchingFields`: matching a field is an
  [Index](#index)'s `List`.
- **A read takes one lookup per store per object.** A managed node is one
  NodeClaim entry, which carries its Node. A value aggregated across objects
  is a derived field.
- **Readers tolerate lag between stores.** An object and the fields derived
  from other stores may be from different moments, and converge.
- **An object read without a copy is read-only.** It's the informer's own
  object, as are a NodeClaim entry's `Derived.Linked.Node` and a `NodeView`'s
  `NodeClaim()` and `Node()`. Writing one, even through the client, writes the
  cache: `Create`, `Update`, `Patch`, `Status().Patch` and a `Delete` that
  leaves the object in storage decode the server's response into the object
  they're passed. storelint reports a client write of one, and any other
  write through one. Write a `DeepCopy`, and read conditions with
  `StatusConditions(status.WithObservedOnly())`.
- **Read an object that has a store through its `Reader`, and write it
  through the client.** A controller that reads through Readers takes a
  client of `client.Writer` and `client.StatusClient`.

## Reacting

A controller wakes on a store's source, narrowed to the fields it acts on:

```go
controllerruntime.NewControllerManagedBy(m).
	Named("node.termination").
	WatchesRawSource(nodes.Source(state.SemanticTileOf(nodes.Reader, func(_ string, e node.Entry) any {
		if e.Object.DeletionTimestamp.IsZero() {
			return nil
		}
		return e.Derived.Usage.Pods
	}))).
	Complete(c)
```

- **`Source(tile)`** enqueues every key the store holds, then each key that
  appears, disappears, or whose tile of `Old` and of `New` differ, by the
  tile's `Equal`. The tile is the store's own, or `Source` panics, so a
  controller's wake and a `DeriveFrom` can share one, as disruption's
  `NodeClaims.DisruptionInputs` and `node.Store.RepairMatches` are. A tile of a
  value without an `Equal` is a `state.SemanticTileOf`, compared semantically.
  The tile runs twice on every change. `Source(nil)` enqueues every change.
- **A controller reconciles the key of the store it wakes on.** When it acts
  on several objects that belong together, it wakes on the store whose entry
  carries them, as node hydration wakes on NodeClaims.
- **A store keyed by name or `types.NamespacedName` names its requests.** One
  keyed by anything else, such as `cluster.Cluster`, is a source only under
  `Wake`.
- **`state.Requires(stores...)`** holds a controller's workers until the stores
  it reads are synced, and enqueues nothing.
- **`state.Wake(count, sources...)`** folds every change of its sources, each
  a store's `Source` or another `Wake`, into one empty request, for a
  controller that reconciles the whole cluster at once. `count`, if it isn't
  nil, is called for each change before it's enqueued, for a controller that
  skips work while nothing it wakes on changed, as disruption's consolidation
  does.
- **Metrics are built at scrape time, not reconciled.** A metrics controller
  registers a `metrics.Collector` whose collect reads its stores with
  `client.UnsafeDisableDeepCopy` on each scrape, and never polls; a duration
  is observed once by the first reconcile that sees it end, woken by a
  `Source` narrowed to what ends it, and measured from the object's own
  timestamps, so a reconcile that coalesces changes observes what one per
  change would. What it has seen of the object, such as the durations it
  observed, is held on the object's entry, as the pod metrics hold
  `pod.Derived.Progress`.
- **`RequeueAfter` is for wall-clock deadlines only,** such as a TTL or a
  timeout, marked `//storelint:deadline <reason>`. A controller reacting to
  state wakes through a source. A controller that must poll something no
  store holds marks it `//storelint:poll <what it polls>`.
- **A controller never subscribes**, since `Source` is the only way to follow
  a store. Work a change triggers runs in a controller that watches a source, and a `Source` that must enqueue other
  keys than the store's, such as `node.Unhealthy.Source`, which enqueues the
  unhealthy Nodes under the counts that changed, starts the store's `Source`
  on a queue that maps each request.

## Startup

```go
s := cluster.New(ctx, clk, mgr.GetClient(), cloudProvider) // the overlay client; New overlays the provider's NodeClass kinds on it
defer s.Close()
lo.Must0(s.Register(mgr))
op.WithControllers(ctx, controllers.NewControllers(ctx, mgr, ..., s, ...)...).Start(ctx)
```

1. **`cluster.New` constructs the shared stores,** their `DeriveFrom`s and their
   handles, the CapacityQuotas' Derives, their enforced quota among them,
   and holds through them, whatever the CapacityQuota feature gate: without
   it the CapacityQuota store is never started, holds nothing, and its Derives
   count nothing. It reads the gate once, to decide whether `State.Register`
   starts that store. With it, the enforced quota is derived as the store
   applies each CapacityQuota, so a controller that `Requires` the
   CapacityQuotas runs only once every quota is enforced and counting: no
   controller's write puts a quota in force.
2. **`State.Register(mgr)` starts every shared store, once**, as a manager
   runnable, and registers no controller.
3. **`controllers.NewControllers` builds every controller,** the quota
   status controller (`capacityquota.NewController`, given
   `State.CapacityQuotas`) included, with the CapacityQuota feature gate.
4. **A controller's `Register`** declares its sources and `Requires`, and
   passes its policy to any `pkg/cluster` builder that needs one, as legacy
   repair calls `Cluster.DeriveNodeHealth` and
   `NodePools.DeriveLegacyNodeHealth` with its replace policies. A builder
   builds its field once per State: a second call panics, naming the field.
5. **`WaitForSync` orders startup.** Each object store applies its source once synced and marks itself
   synced, and each controller's workers wait on its sources and `Requires`.
   No constructor outside `pkg/state` and `pkg/cluster` calls a builder or
   registers a subscriber.
6. **`State.Close` runs once the manager's `Start` returns.** Every store
   `cluster.New` built stops following the overlay, and every expiry timer
   stops.

- **A controller declares the stores it reads with `state.Requires` in
  `Register`.** A store's sync is one-way and bounded by its first List, so
  gating the start is enough.
- **An unbounded condition is waited on in `Reconcile`, and woken on.** "No
  NodeClaim is launching" may never hold, so the provisioner and disruption
  check `NodeClaimsLaunched` and wake on `Cluster.LaunchedSource`, which wakes
  once the counts `NodeClaimsLaunched` reads hold the change; a wake on the
  NodeClaim store can come before they do. A wait returns without a
  `RequeueAfter`, and the provisioner's woken pass schedules the batch the
  wait consumed. They wait the same way while a NodePool's NodeClass is
  pending, and wake on `NodeClasses.Source(nodeclass.FeedInputs)`. See
  [The instance type layout](#the-instance-type-layout).
- **Every kind cluster state follows reads through the overlay.** The
  operator overlays `cluster.Kinds`, and `cluster.New` overlays the cloud
  provider's `GetSupportedNodeClasses` on the overlay client it's given, so the
  provider is the one source of the NodeClass kinds, then reads each kind's
  newest versions through it.
- **A suite's cluster state follows the envtest cache and the overlay**, as
  under the manager. See [Testing](#testing).

## Placement

- **Object data and what's derived from it live in `pkg/cluster`; acting on
  it lives in `pkg/controllers`.** No store exists outside `pkg/cluster` and its
  subpackages, however many controllers read it: a controller builds no store
  and no `DeriveFrom`.
- **A derived field and its `DeriveFrom` live together,** in the subpackage of the
  entry it's on, such as the pods' usage on a Node's entry in `node`.
- **Cluster-wide values live on the `Cluster{}` entry,** whoever reads them,
  each a named field of `clusterwide.Derived` written by its own conditional-count
  `DeriveFrom`, a zero key not counting. There's no other single-number store.
- **A hydrator lives with its kind:** a controller that only fills a store,
  through a feed or a handle, and writes nothing to the API server lives in
  its kind's `pkg/cluster` subpackage, as the instance type feed in
  `instancetype`, the NodeOverlay evaluation in `nodeoverlay`, which writes
  `Adjustments` and each NodeOverlay's `Validation`, and the PVC driver feed
  in `pvc` do; the Derives that read what it writes are built with the shared
  stores. A controller that acts on what it reads, or writes to the API
  server, such as a status controller that reports a derived field, lives in
  `pkg/controllers`, with the handles `pkg/cluster` gives it.
- **What follows from an object alone is derived, not held or fed**, so the
  store's sync covers it: the enforced quota is a `DeriveFrom` of each
  CapacityQuota's `ObjectTile` onto its own entry, and the quota status controller only
  reports it, as the CapacityQuota's `SelectorValid` condition.
- **Policy lives with its owner:** repair matching in `node/health`,
  disruptability and budgets in `disruption`. A field whose value needs a
  controller's policy is derived in `pkg/cluster` through a builder the
  controller calls from `Register` with its policy, such as
  `Cluster.DeriveNodeHealth(nodes, unhealthy)`; if the controller isn't
  registered, the field reads zero. `pkg/cluster`'s node functions do no I/O
  and carry no policy.
- **`pkg/state` holds the kind-free primitives,** `pkg/cluster/<kind>` holds
  one subpackage per object kind, which import each other in one direction,
  and `pkg/cluster` wires them into `State`.

## The node layout

```go
// package nodeclaim
type Entry = state.Entry[*v1.NodeClaim, Derived]
type Derived struct {
    Linked LinkedNode // a state.Value from the Node store; zero while in flight
    Cost   float64    // a state.Value from its own entry, reading its NodeClass, instance type and offering
}
type LinkedNode struct {
    Node  *corev1.Node // the Node whose owner reference names this NodeClaim
    Usage node.Usage   // that Node's entry's usage
}
// package node
type Entry = state.Entry[*corev1.Node, Derived]
type Derived struct {
    Usage               Usage
    RepairPolicyMatches []repair.Match
    Requirements        scheduling.SharedRequirements
    DaemonOverhead      *DaemonOverhead
}
```

- **A node's identity is its `NodeKey{NodeClaim, Node}`.** Exactly one field
  is set: a managed node keys by its NodeClaim's name from the moment the
  NodeClaim is created, before it has a providerID or a Node, until its entry
  drops; an unmanaged node keys by its Node's name. The providerID is never a
  key: `NodeClaimsByProviderID` indexes it.
- **NodeClaims are the managed nodes, launched or in flight:** an object store
  keyed by name. A NodeClaim's `Derived.Linked` is the Node its owner
  reference links and that Node's entry's usage, and `Derived.Deleting`, a
  self-`DeriveFrom` over the NodeClaims' `ObjectTile` of its deletion
  timestamp or terminating instance that holds the disruption queue's
  deletion marks, and `Derived.Nominations`, a held-only count only `Set`
  moves, a `DeriveFrom` over the pods' `ObjectTile` that contributes nothing:
  `Nomination.Nominate` `Set`s one per pending pod a
  scheduling pass placed on the node, keeping no `Hold`, sourced by the pod and keyed by the
  NodeClaim it names, an in-flight one among them, for `NominationWindow`,
  refusing a `Deleting` node. `Deletion.Reserve` holds a candidate's disruption against
  its NodePool's budget (`NodePools.ReserveDisruption`, which admits under the
  NodePool store's lock and which a reboot takes too), and the
  `DisruptionHold` it returns `Mark`s the node, a covered hold on `Deleting`
  that refuses a nominated node; `Release` ends both, and each expires at its
  TTL. Disruption, static provisioning,
  limits and nominations read no other node store, but for repair; a node's
  pods they read from `PodsByNode`.
- **Nodes are every Node:** an object store keyed by name. A Node's `Derived`
  holds the usage of the pods bound to it, from the pod store keyed by
  `spec.nodeName`, its CSINode's drivers (`node.Usage.CSIDrivers`) and its
  repair policy matches (`RepairPolicyMatches`), which live only here. It has
  no NodeClaim. It's the source of each NodeClaim entry's `Derived.Linked`, and
  only the scheduler, the metrics, disruption's repair and the controllers
  keyed by Node, such as termination and node health, read it.
- **A Node's daemon overhead is contributed by the DaemonSets that schedule
  to it.** `node.Derived.DaemonOverhead` is a `DeriveFrom` of the DaemonSets'
  `Templates` onto the Node store, keyed by a `MatchingLabels` selector of each
  `Template`'s requirements through a `LabelIndex` of the Nodes, post-filtered
  by `Template.Schedules`, which registers the `AnyTerm` of an index of the
  Nodes' taints: each DaemonSet contributes what it requests, its `Latest`
  pod's requests while it has one and its template's otherwise, summed, and
  apart from those with DRA requirements. A Node no DaemonSet schedules to holds
  nil, which `For` reads as zero pods. A pod binding to the Node and a
  DaemonSet's status change recompute nothing; a `Template` change recomputes
  only the Nodes it scheduled to or schedules to now, and a Node's relabel or
  taint re-checks that Node alone, in its own write. The NodeClaim entry carries
  the overhead in `Linked.DaemonOverhead`. A `Template` matches a Node's labels
  with its requirements, built once, without allocating. `NodeView.DaemonOverhead` and
  `NodeView.DaemonSetRemaining`, less the DaemonSet pods bound to the Node,
  computed on each read, read it while the view's labels and taints are the
  Node's own, an unmanaged Node's or an initialized managed Node's that isn't
  rebooting; the scheduler computes the rest from the pass's DaemonSet pods.
- **Repair follows the link to the Node.** Disruption's repair takes the
  NodeClaim entry's linked Node's name (`ViewOfNodeClaim(e).NodeName()`),
  `Get`s it from the Node store with `client.UnsafeDisableDeepCopy`, and reads its
  `Derived.RepairPolicyMatches`; a node in flight has none. It wakes on
  `node.Store.RepairSource`, the Node store narrowed to its `RepairMatches`
  tile, each managed Node's number of matches.
- **Two `DeriveFrom`s join them:** pods → the Node entry's `Usage`, keyed by
  `spec.nodeName`; the Node entry → its NodeClaim entry's `Derived.Linked`,
  keyed by the Node's owner reference, once cluster state tracks the Node and
  the owner reference's UID is the NodeClaim entry's. A Node whose owner
  reference names another UID, such as one left from an earlier NodeClaim of
  the same name, joins nothing. The join is keyed by a selector of the
  NodeClaim store's UID index, so a NodeClaim that appears, or is recreated
  under the name, is joined in its own write. A
  pod event writes the Node entry, then its NodeClaim entry, and the `DeriveFrom`s from the
  NodeClaim store recompute on the NodeClaim's change, comparing an equal
  contribution away.
- **From a Node to its NodeClaim, follow the owner reference:**
  `nodes.Get(pod.Spec.NodeName)`, `node.OwnerNodeClaim(n)`, then
  `nodeClaims.Get`. No field holds the link. Code that starts from a Node
  before or without its owner reference, such as termination, legacy repair,
  pod events, the eviction queue and the Node and ResourceSlice event mapping
  of the NodeClaim lifecycle and consistency controllers, finds its NodeClaim
  by providerID through `NodeClaimsByProviderID`
  (`nodeutils.NodeClaimForNodeFrom`, `nodeclaimutils.WithProviderID`), and
  `Requires` the NodeClaim store where nothing else enqueues every key.
- **`NodeView` is how a reader sees a node's facts:** a concrete struct of
  three pointers (NodeClaim, Node, usage) and `Derived.Deleting`, passed by
  value, from `cluster.ViewOfNodeClaim(entry)` or `cluster.ViewOfNode(entry)`,
  since Go defines no methods on an alias of another package's instantiated
  generic type. `ViewOfNode` views a Node from its own entry, unmanaged or
  managed, as termination reads a managed Node: without its NodeClaim, so its
  facts are the Node's own. Its methods are `Key`, `NodeName` (the Node's
  name, `""` while in flight, which pods' `spec.nodeName` compare against; not
  an identity), `Managed` (a NodeClaim, or a Node that isn't `Unmanaged`:
  over Node entries, `ViewOfNode(e).Managed()` is exactly
  `!Unmanaged(e.Object)`), `Deleting` (the one definition of a node's
  deletion: a managed node's follows its NodeClaim, the deletion mark, the
  NodeClaim's deletion timestamp or a terminating instance; only an unmanaged
  Node's follows the Node's deletion timestamp, so a managed Node viewed
  without its NodeClaim is never deleting), `Pods` (the count bound to the
  Node), `Labels`, `Annotations`, `Taints`, `Capacity`, `Allocatable`,
  `Available`, `PodRequests`, `PodLimits`, `DaemonSetRequests`,
  `DaemonSetLimits`, `DisruptionCost`, `HostPortUsage` and `VolumeUsage` (the
  view's own copies, which a scheduler adds simulated pods to),
  `Initialized`, `RebootInProgress`, `ProviderID`, `HostName`, `Name` (for
  logs), `Requirements` and `Complete`, and `NodeClaim()` and `Node()` (the
  store's, read-only).
  Labels and taints come from the NodeClaim until the Node registers; capacity
  and allocatable from the NodeClaim, in place of the Node's zero quantities,
  until it initializes.
- **A node's requirements are derived once from its Node's labels.**
  `node.Derived.Requirements` is a `DeriveFrom` of the Nodes' labels tile onto
  each Node's own entry, so it recomputes when the Node's labels change, never
  as pods bind to it or its status changes, and the NodeClaim's entry carries it in `Linked.Requirements`.
  It's a `scheduling.SharedRequirements`, a read-only wrapper in
  `pkg/scheduling`, which alone can copy a `Requirement`'s values: it exposes
  `Compatible`, `IsCompatible`, `Intersects`, `Has`, `Keys`, `Len`, `Equal`,
  `Same` and `Clone`, which returns `scheduling.Requirements` a reader may
  change; no method changes the shared value. `NodeView.Complete()` is whether
  the node's labels are known: its Node has registered, or it's unmanaged.
  `NodeView.Requirements()` is the Node's derived requirements once complete,
  and before, a NodeClaim's `spec.requirements`, built on each read. The
  provisioner folds a NodePool's template labels into the requirements, and
  resolves each custom label it writes from them, so every label it writes is
  one they allow; but a custom label resolved from a requirement of several
  values, and the cloud provider's labels written at launch, such as the zone,
  pin values the requirements leave open. So the requirements of a node that
  isn't complete are a superset of its future labels: CapacityQuotas match
  them, but the scheduler, which would otherwise bind a pod to an in-flight
  NodeClaim on a value it hasn't pinned, reads the labels of a node that isn't
  complete and the shared requirements of one that is.
- **A CapacityQuota selects a node by its requirements** (`Quota.Selects`):
  `Requirements().IsCompatible(selector)`, with
  `AllowUndefinedWellKnownLabels` only while the node isn't complete, as a
  NodeClaim's requirements leave a well known label open; a complete node's
  requirements are its labels, for which `IsCompatible` agrees with
  `labels.Selector.Matches`. A NodeClaim counts against every quota that
  selects it, by its requirements until its Node registers, and an unmanaged
  Node by its own; `Quota.MayMatch` matches a solve's launch requirements as
  the incomplete case does.
- **The enforced quota is derived.** `capacityquota.Derived.Enforced` is a
  `DeriveFrom` of the CapacityQuotas' `ObjectTile` onto each CapacityQuota's
  own entry: a `state.Value` of the `*Quota` built from its spec, or nil for
  a selector `cluster.SelectorError` rejects, versioned by the CapacityQuota's
  UID and `Generation`. The CapacityQuota's status is a subresource, so its
  generation moves with its spec alone, and `Quota.Equal` compares by UID and
  generation: a status patch keeps the derived quota and re-checks nothing.
  Karpenter decides nothing about a CapacityQuota itself, and no controller enforces
  one: applying it is enough. An invalid selector is reported, not logged, as
  the CapacityQuota's `SelectorValid` condition, which the quota status
  controller (`pkg/controllers/capacityquota`) writes, woken on the
  CapacityQuota store's `Source` narrowed to the generation and whether the
  derived quota is nil.
- **A quota's selector change counts in its own commit.** Each source's key is
  a `quotaSelector` over its `NodeView`, whose `Term` is any quota's enforced
  quota: the self-`DeriveFrom`'s write of a quota's `Enforced` touches it, and
  each registered source re-checks that quota alone (`Matches`) in the same
  commit, so no reader sees a quota enforced without what it selects counted,
  nor its old selection counted under its new selector. A source's selector
  is equal while what `Quota.Selects` reads of its view is: a complete view's
  requirements by reference, and an incomplete one's NodeClaim
  `spec.requirements`, so a write that leaves them, such as a pod bound to the
  Node, resolves nothing again. A hold follows its NodeClaim's selector once
  the NodeClaim exists, as every selector `DeriveFrom`'s does. `CapacityQuotas.Reserve`
  refuses, inside `admit` under the CapacityQuota store's lock, a quota it
  chose that isn't enforced as it admits, with a `QuotaRefusal` whose
  `NotSynced` is set, which the provisioner returns as
  `ErrCapacityQuotasNotSynced`, so the round retries and drift doesn't back
  off. `CapacityQuotas.Synced` is the CapacityQuota store's sync.
- **No CapacityQuota is held unenforced once synced.** The self-`DeriveFrom` is
  a source of the store, synced once its constructor's sweep is, and a
  subscriber of it: on each key the store applies, the `DeriveFrom` derives the
  quota, and the Derives into `Used` and `Counted` count what it selects, in
  that commit, before the store's first sweep finishes and it reports
  synced. "should be synced only once every CapacityQuota that existed before
  it started is derived and counting" and "should be synced at once, with
  every CapacityQuota derived and counting, when built over sources that
  synced before it" spec both.
- **Relabels are tolerated.** A quota is enforced only at creation, through
  `Reserve`. A relabel moves a source between quotas without admission, and one
  that takes a quota over its limit is counted, as Kubernetes ResourceQuota
  treats changes after admission.
- **What only a managed node has are functions of its `nodeclaim.Entry`:**
  `Launched`, `Registered`, `InFlight` (`Derived.Linked.Node == nil`),
  `Nominated(e)` and `HasBufferPods`. They do no I/O and carry no policy.
  Anything that addresses a node, such as a nomination, the deletion mark or a
  disruption candidate, uses the managed node's entry: Karpenter holds
  nothing on unmanaged nodes.
- **An unmanaged Node has no owning NodeClaim and no `karpenter.sh/nodepool`
  label**, and is read from the Node store through `node.Store.Unmanaged(opts...)`,
  a typed index of the Node store.
- **A new Node is registering until its owner reference is set.** It carries
  its `karpenter.sh/nodepool` label from kubelet registration, a provider
  contract, so it's neither unmanaged nor a second node: its NodeClaim's entry,
  in flight, already represents it, and the machine counts once. Pods bound
  meanwhile count on the Node's entry and join the NodeClaim's entry once the
  owner reference lands.
- **The scheduler's existing capacity** is each launched NodeClaim's node that
  isn't `Deleting`, and each unmanaged Node that isn't `Deleting`, read
  without a copy (`Provisioner.ExistingNodes`); the deleting ones' pods
  reschedule.
- **The cluster-wide values are the synthetic `Cluster{}` entry's
  `clusterwide.Derived`**, read with `Cluster.Get(clusterwide.TheCluster)`, each field a
  `state.Count` (or `node.Counts`) toward `TheCluster` from its own `DeriveFrom`:
  `UnlaunchedNodeClaims` and `LaunchedNodeClaims` from the NodeClaim store,
  every NodeClaim, in flight and deleting ones included, counting toward one
  by `Launched`; `UnmanagedNodes` from the Node store; and
  `NodeHealth`, the tracked Nodes and those legacy repair's policies find
  unhealthy, from the Node store once legacy repair calls
  `Cluster.DeriveNodeHealth`. Legacy repair's per-NodePool counts are
  `nodepool.Derived.LegacyNodeHealth`, from `NodePools.DeriveLegacyNodeHealth`,
  apart from the matcher's `NodeHealth` the repair breaker reads.
- **A NodeClaim's cost is on its own entry.** `nodeclaim.Derived.Cost` is the
  price the `NodeClaimPriceProvider` gives for the NodeClaim alone, or its
  offering's price, the first offering of its NodeClass's instance type in its
  zone and capacity type, and of its reservation for a reserved NodeClaim,
  with the NodeOverlays its own labels meet applied, which carry its
  NodePool's name and template labels from its creation, so a NodePool's
  labels changed after launch don't reprice its NodeClaims: a `DeriveFrom` from the
  NodeClaim store onto itself, keyed by the NodeClaim's name while it has
  every label that prices it. The provider's price for the NodeClaim alone
  comes from neither the published set nor the overlays, so it waits on
  neither; the offering's price is 0 until the NodeClaim's NodeClass, by its
  own `NodeClassRef`, has its instance types published, and with the
  NodeOverlay feature gate its NodeOverlays evaluated, for its current
  generation. An offering the instance type stores don't have then prices it
  at 0, logged once per offering.
- **A NodePool's entry sums its NodeClaims**, one `DeriveFrom` per field of
  `nodepool.Derived`, each keyed by the NodeClaim's NodePool label: `Usage`, which
  reads the NodeClaim's launch capacity off its entry, the `NodeClaims` counts
  and `Drifted` (a `state.Count`), each a `DeriveFrom` of the NodeClaims'
  `ObjectTile`, `Disruption`, which reads the NodeClaim's linked Node and
  deletion mark, and `Cost`, a `cluster.Cost` summing each NodeClaim's
  `Derived.Cost` in millionths, so that the sum returns exactly to zero once
  its NodeClaims are gone, which the NodePool metrics and balanced
  consolidation read through `Cost.PerHour`.
  A NodePool's `Cost` goes with its entry.
- **A NodePool's drift back-off is held only.** `DriftBackoff` and
  `DriftWindow` are each a `DeriveFrom` of the NodePools' `ObjectTile` onto the
  NodePool store that no NodePool contributes to, so only disruption's holds set them, through
  `DriftBackoffs`: the back-off with no TTL, until a successful replacement or
  `ResetUndrifted` releases it by the NodePool's name (`Derivation.Release`),
  and the window until its end, whose expiry notifies the entry and wakes
  disruption. Each failure `Set`s both at the next level (`Arm`, then
  `Record`), the window
  admitted only while the back-off is the one read and the level only while
  the window is the one just held, a compare-and-swap in `admit`. Both end
  with the NodePool or a new UID. Readers read them through
  `DriftBackoffOf`, `DriftWindowOf` and `DriftBackoffAt`.

## The instance type layout

```go
// package nodeclass
type Entry = state.Entry[status.Object, Derived] // the feed's progress, read with ProgressOf
// package instancetype
type Key struct { NodeClass v1.NodeClassReference; Name string }
type OfferingKey struct { NodeClass v1.NodeClassReference; InstanceType, Offering string } // Offering: its requirements' string
type Object struct { *cloudprovider.InstanceType; Generation int64 }                      // the provider's, shared and immutable
type Offering struct { *cloudprovider.Offering; Generation int64 }
type Entry = state.Entry[Object, Derived]
type OfferingEntry = state.Entry[Offering, OfferingDerived]
```

- **The stores are flat, NodePool → NodeClass → instance type → offering**,
  each under its own key. `NodeClasses` is an object store per kind
  `GetSupportedNodeClasses` returns, keyed by name, read by the
  `NodeClassReference` a NodePool holds. The feed's progress on each
  NodeClass, `FeedProgress`, is three held-only fields of its entry
  (`HeldField`): `Published`, the generation whose instance types are
  published, and `Attempted`, the generation the feed last asked the provider
  about, which the feed `Set`s through `InstanceTypePublisher`, and
  `OverlaysEvaluated`, the published generation the NodeOverlay evaluation
  matched the overlays against, which it `Set`s through `Adjustments`. Each
  field has one writer, which writes it without reading another, so no mutex
  serializes them. A reader and a `Source` read the NodeClass and its progress
  off one entry, with `ProgressOf`, and the progress goes with the NodeClass,
  so a NodeClass recreated under a name never reads its predecessor's
  generations. `Publish` sets `Published` before `Attempted`, so a reader
  between the two sees the generation published. The instance
  types and offerings are `NewStore` stores. The instance types are indexed,
  unexported, by NodeClass; an instance type's offerings are found through
  its stored object's `Offerings`, which are the offering entries the feed
  fed with it.
- **The provider computes, cluster state keeps.** The provider's
  `InstanceTypes(ctx, nodeClass)` returns a NodeClass's set and the NodeClass
  generation it reflects (`cloudprovider.InstanceTypeSet`), and
  `InstanceTypeChanges()` emits the NodeClasses whose sets changed out of
  band, an empty name meaning every NodeClass. It keeps no instance type
  cache for core, and core never calls it but from the feed.
- **The instance type feed is the stores' one writer**, the controller in
  `pkg/cluster/instancetype`, keyed by NodeClass name, which
  writes through the `InstanceTypePublisher` handle (`Publish`, `Attempt`,
  `Drop`). It publishes every NodeClass the stores hold, whether or not a
  NodePool references it, so the provider is asked about an unused or
  unready NodeClass too, and may fail for it harmlessly. It wakes on each
  NodeClass's object's resourceVersion (`NodeClasses.NamedSource`), on
  `InstanceTypeChanges()`, and, for each NodeClass the stores hold, on a
  one-hour floor resync, a `//storelint:poll` of the provider's instance
  types, which no store holds until the feed asks. Its reconcile reads the
  NodeClass's entry and asks the provider outside every lock, with a context
  bounded by `instancetypes.Timeout`, one minute. It publishes only a set the provider
  reports for the NodeClass's current generation. A provider behind that
  generation, an error, or a timeout keeps the set the stores hold and
  requeues. Every outcome records the generation as `Attempted`.
- **Only the NodeClass going drops it:** its progress goes with its entry,
  and then `Drop` drops its instance types and offerings, so no reader sees a
  published generation without its entries, and drift never reads an instance
  type as gone from a NodeClass that reads as published. A NodePool that stops
  referencing a NodeClass leaves it published.
- **A publish is entry by entry, like an informer's relist:** it `Feed`s each
  instance type and offering the set adds or changes, each at the set's
  generation, then drops what the set no longer has, offerings before their
  instance types, by feeding the zero entry. It then records `Published` and
  `Attempted` in one write, conditioned on the NodeClass entry read before
  the provider was asked: a NodeClass whose UID or resourceVersion changed
  since, or whose `Published` did, conflicts, and the feed requeues having
  recorded neither. The keys hold no generation, so a
  republish updates entries in place. An entry equal to the stored one, by
  what the provider reports rather than what an instance type caches, is left
  as it is and notifies no one. There's no atomicity across entries: a reader
  may see some entries at the new generation and some at the old, each
  current on its own.
- **A NodeClass is published, pending or failed at its current generation**
  (`nodeclass.FeedStatusOf`, `InstanceTypes.FeedStatus`):
  - **published:** `Published` is its generation (`Published`,
    `InstanceTypes.Synced`), an empty set included.
  - **pending:** `Attempted` is behind its generation, so the feed hasn't
    asked the provider about it yet. A new NodeClass is pending, and a spec
    change makes one pending, until the feed runs again.
  - **failed:** `Attempted` is its generation and `Published` isn't, after a
    provider error, a timeout, or a provider behind the generation.

  Once the feed has run for a generation, only its next spec change makes it
  pending again. A read checks the status each time, since each spec change
  unsyncs the NodeClass until the feed publishes again.
- **A pass that decides across NodePools waits on pending and skips failed.**
  The provisioner, for the NodePools it schedules to, and disruption, for
  every managed NodePool, check `InstanceTypes.Pending` before they decide. While
  a NodePool's NodeClass is pending, the pass returns without acting and
  without a `RequeueAfter`, and wakes on `NodeClasses.Source(nodeclass.FeedInputs)`,
  the NodeClasses' generations, `Published` and `Attempted`. A NodePool whose
  NodeClass failed, or doesn't exist, is skipped, and the pass decides on the
  others, so one broken NodeClass can't block every NodePool.
- **NodeOverlays adjust at read time.** The NodeOverlay evaluation reads the
  `NodeOverlays` object store, matches each valid overlay against every
  NodeClass's instance types, and `Publish`es its adjustments, keyed as the
  instance types and offerings are, to synthetic stores that one-key
  `DeriveFrom`s of a `state.Value` carry onto `instancetype.Derived.CapacityOverlays`
  and `OfferingDerived.PriceOverlays`. Each adjustment keeps its weight and
  the condition on the NodePool's name and template labels that the
  instance type couldn't decide. `InstanceTypes.NodePool(np)` reads the
  NodePool's NodeClass's instance types through the index and resolves the
  adjustments the NodePool meets, highest weight first: an instance type no
  overlay adjusts is the provider's own, and an adjusted one a copy for the
  read. With the NodeOverlay feature gate, read once in `cluster.New`, it
  reads as not synced until the NodeClass's `OverlaysEvaluated` is its
  `Published`, so a republish reads as unevaluated until the controller,
  which wakes on each NodeClass's generation and `Published`, evaluates it.
- **Consumers read the stores:** the provisioner, disruption's candidates,
  static reservations and transient capacity and deletion cost read
  `InstanceTypes.NodePool`; a NodeClaim's cost reads its instance type and
  offering by key; drift reads the NodeClaim's
  instance type by key (`InstanceTypes.InstanceType`); consolidation and
  deletion cost wake on the offerings' `Terms` and the instance types'
  `Shapes` tiles, and the provisioner on them while a pod is pending.

## Lint

`hack/storelint` reports the following, where `pkg/cluster` is `pkg/cluster`
and each of its subpackages (`sigs.k8s.io/karpenter/pkg/cluster/...`):

- a raw `*state.Store` exported from `pkg/cluster`, as a field or a
  function's result, which would let its caller write the store: it exports
  the store's `Reader`;
- a store, `DeriveFrom` or index (`NewObjectStore`, `NewStore`,
  `DeriveFrom`, `NewIndex`) built anywhere
  but `pkg/state` itself, `pkg/cluster` or a test;
- outside `pkg/state` and `pkg/cluster`, a call of a `pkg/cluster` builder
  anywhere but a `Register(context.Context, manager.Manager) error` method or a
  test. A builder is a function or method that carries the `builds` fact,
  which storelint exports for each `pkg/cluster` function and method that
  builds one of the above, itself or through a function or method it calls,
  such as `Cluster.DeriveNodeHealth`, or a subpackage's `New`; `cluster.New`,
  which builds the state every controller is given, carries none. There's no
  exception: the CapacityQuotas' Derives, the enforced quota among them, are
  built in `cluster.New`;
- a `DeriveFrom` whose target, a variable or field of the package, is read only as
  a source (`Source`, `Synced`, `Close`): wake on the source
  store's narrowed `Source` instead;
- a shared store added to a manager anywhere but `cluster.State.Register`: a raw
  store in `pkg/cluster`, or a kind's `Store` anywhere, such as `*node.Store`,
  which runs as a manager runnable;
- a `RequeueAfter` in a controller that reads stores, unless the line carries
  `//storelint:deadline <reason>` or `//storelint:poll <what it polls>`;
- a `DeriveFrom`'s `field` that returns its parameter, the
  whole `Derived`, rather than the address of one field (`&d.X`): a func
  literal, a function the package declares, or a variable assigned one;
- a `DeriveFrom`'s `key` or value that calls `Get`, `List` or
  `Keys` of a `pkg/state` store, `Reader` or `Index`, outside tests: nothing
  recomputes it when that store changes, so a `DeriveFrom` from the store carries
  what it needs onto the source's own entry. It resolves the funcs as `field`'s
  check does, and doesn't follow calls out of them;
- a `Contribution` type without a `statetest.ExpectContribution` test in the
  package that declares it, `pkg/state` included: a shared contribution is
  checked once, where it's declared, and a package that only uses one owes no
  test of it;
- a map or slice field of a store's fields without a `// bounded:` comment;
- a client write of, or `StatusConditions()` on, an object a store holds: a
  field of a `pkg/cluster` value, such as a NodeClaim entry's `Derived.Linked.Node`;
  the `Object` of an entry a read returned with `client.UnsafeDisableDeepCopy`,
  a `pkg/cluster` function returned, or a function was passed; a `NodeView`'s
  `NodeClaim()` or `Node()`; or a variable holding one;
- outside `pkg/state`, tests included, a write through an object a store
  holds, which changes it for every reader, and for every other spec: an
  assignment or `++`/`--` to a part of it (`e.Object.Spec.X = v`), a map
  element store, `delete` or `clear` of a map it holds
  (`e.Object.Labels[k] = v`), a slice element store
  (`e.Object.Spec.Taints[i] = t`), an `append` assigned back into it, a
  pointer-receiver `Set*` method of it (`SetConditions`, `SetLabels`), a
  `Set*` on its `StatusConditions(...)`, or controllerutil's `AddFinalizer`
  or `RemoveFinalizer` of it. The object is one the client-write rule above
  names. The write may be through a local, which is what its last assignment
  before the write, by position, holds, or through a pointer to a part of it
  (`p := &e.Object.Spec`); a local copy of a struct shares its maps, slices
  and pointers but not its own fields. A write of a `DeepCopy` isn't one. In
  `pkg/cluster`, the fields of its own types aren't a store's objects, but what
  its reads without a copy return is. A write of an entry's `Derived` is the
  `Derived` rule's, below. It misses a write through a struct field a store's
  object was stored on (a disruption `Candidate`'s `NodeClaim`), a slice or
  map element a held object was put in, a func it was passed to (any function
  but controllerutil's two, and any method but `Set*`), an `append` whose
  result isn't assigned back, which can still write the store's backing array,
  and an object a local was reassigned on another branch than the write's;
- a `client.MatchingFields` passed to a store's or an index's `List`, which
  panics on it;
- outside `pkg/cluster`, a node fact `NodeView` owns read straight from a node
  entry: any field of a NodeClaim entry's `Derived.Linked.Node`, and the `Labels`,
  `Spec.Taints`, `Status.Capacity` or `Status.Allocatable` of a
  `nodeclaim.Entry`'s or `node.Entry`'s `Object`. A NodeClaim's own spec and
  status, such as its `NodeClassRef` or conditions, are read from the entry's
  `Object`;
- outside `pkg/state`, tests included, an assignment to an entry's `Derived` or
  a part of it (`e.Derived`, `e.Derived.X`, `p.Derived.X` through a pointer to
  the entry, or through a local defined as `&e.Derived` or `&e.Derived.X`):
  only `DeriveFrom`s, and the holds reserved through them, write `Derived`;
- outside `pkg/state` and tests, a `Reserve*` call returning holds (a
  `*state.Hold`, a slice of them, or a struct holding one, such as
  `cluster.Reservation`) from which a path reaches a return, or the call again
  around a loop, without the holds being released, returned, stored on a field
  or passed on. It's a flow check on the function's SSA, and approximate: the holds are
  followed through locals, conversions, slicing and indexing; any call they're
  passed to, `append` among them, takes them over, and isn't followed further;
  a branch on whether there are none (`c == nil`, `len(c) == 0`, `n <= 0` for
  an `n := len(c)`) holds none on its empty side; a branch on how many there
  are, such as a loop over them or over a slice cut to their length, counts as
  handling them; a path that panics drops nothing. So it misses holds dropped
  inside a loop that handles only some of them, or by whatever they're passed
  to, and it can't see that a refusal (`overReplicas`, a `QuotaRefusal`) means
  nothing was granted: such a path releases what it was given all the same.
  It checks only functions named `Reserve*`. A hold is reserved for a named
  source, so there's no count for a caller to compute from a read: a check
  that a read gates a `Reserve` whose `admit` doesn't check it again would need
  knowing what `admit` checks, and isn't made.

depguard (`.golangci.yaml`, run by `make verify`'s golangci-lint) keeps
`pkg/state` kind-free: outside its `_test` files, `pkg/state` and its
subpackages import neither `k8s.io/api/core/v1`, nor
`sigs.k8s.io/karpenter/pkg/apis/...`, nor `sigs.k8s.io/karpenter/pkg/utils/resources`
(the `state-kind-free` rule). Its specs build stores of any kind.

## Adding state

1. Find the source: an API object (an object store), a Go type a feed reports
   or a key alone (a `NewStore` store), or another store's entries (a
   `DeriveFrom` onto an entry).
2. Put the fields on the entry of the object they describe, and comment each
   with what it holds, which store feeds it, and when a source stops counting.
3. Pick the shared contribution for each field (`state.Count`, `state.Sum`,
   `state.Value` for a join, `resources.Resources`). For values one
   contribution computes together, keep them one struct field and write a
   contribution type over it whose `Update` writes each of its fields through a
   shared one, correct on a zero receiver, and, for maps, `Equal`; a custom
   fold only where none fits, saying why.
4. `DeriveFrom` each field on its own, of the tile its key and value read,
   naming the field it writes (`&d.X`), and check a contribution type's laws
   with `statetest`.
5. Read it through its store's `Reader`, or a node's through its `NodeView`.

## Testing

Tests are Ginkgo specs, one `RunSpecs` suite per package.

- **A suite runs against the envtest API server, its cache and the overlay**,
  as the manager does: `test.NewEnvironment` builds them.
- **Each spec builds its own cluster state**, in `BeforeEach`, with
  `expectations.NewClusterState(ctx, env, cloudProvider, opts...)`, which
  builds it over `env.Overlay` and closes it when the spec ends, and builds
  there the controllers under test that take it. A new State reads what the API
  server holds, so no spec sees another's holds, plain stores or derived fields.
  `pkg/cluster`'s own package-internal specs, which can't import
  `expectations`, build it over `env.Overlay` in `export_test.go`.
- **The controller under test gets `env.Overlay`**, as it gets the manager's
  client in production: its writes reach the stores before they return.
- **The suite writes through `env.Client`**, as a third party: it writes to the
  API server directly. `ExpectApplied` and friends wait, by observing the
  overlay, until every store shows each object's resourceVersion or removal:
  the overlay handles each informer event on the informer's goroutine, and
  notifies each store following its Source, which applies the key before the
  overlay's handler returns, so `env.Client`, which wraps the informers the
  overlay listens to, records what the Source served before each event the
  overlay has finished handling. A store built after a write sweeps the Source
  as it's built. It never notifies a store itself. A spec reconciles only the controller under test, and asserts on
  what the stores show.
- **What follows from a write settles asynchronously**: derived fields,
  indexes, counts, wakes and the ends of holds. A spec asserts it with
  `Eventually(func(g Gomega) {...}).Should(Succeed())` or
  `Eventually(...).Should(matcher)`. Every `Eventually` asserts. `Eventually`
  polls real time and never steps `env.Clock`, so a spec that needs time to
  pass steps the clock before the `Eventually`. An assertion that reads only
  the object just written needs no `Eventually`.
- **Production code carries no test-only hooks**: no interface, setter or
  method exists only so a spec can swap or fail a dependency.
- **`env.APIServer`** reads back a controller's write to a kind the overlay
  doesn't record.
- **`NewClusterState` runs the instance type feed**, the production
  `nodeclass.instancetypes` controller, against the State and the suite's
  provider, as an unmanaged controller-runtime controller woken by the
  controller's own `Sources`: the NodeClass stores and the provider's
  `InstanceTypeChanges`. A cleanup registered after `State.Close`'s
  stops it first, since cleanups run last-registered first, and returns once its
  reconcile in flight has returned ("should stop the instance type feed once its
  reconcile in flight returns, and run none after"). A spec that reconciles the
  feed itself, as the feed's own specs in `pkg/cluster/instancetype`'s `controller_test.go` do,
  builds its State with `NewClusterState(ctx, env, cloudProvider,
  WithoutInstanceTypeFeed())`. Nothing creates a NodeClass a NodePool
  references: a suite applies it, in `BeforeEach` where most specs need it.
- **The fake provider's instance types change only through its setters**:
  `SetInstanceTypes`, `SetInstanceTypesForNodeClass`, `SetErrorForNodeClass`,
  `SetObservedGeneration` and `ClearObservedGeneration`, and `Reset`. Each emits
  the NodeClasses it changes on `InstanceTypeChanges`, every one for
  `SetInstanceTypes` and `Reset`; `EmitInstanceTypeChange` emits one and
  changes nothing, and `HoldInstanceTypes` holds the provider's ask for one
  until released. The instance types it reports are its own: a
  spec changes new or copied ones and sets them.
- **The env drains publishes as it drains writes, by observing**: a write
  through `env.Client` of a NodeClass returns once the feed has published it,
  `Published` at its generation, whether or not a NodePool references it; a
  setter returns once a reconcile that started after its change has published
  each NodeClass it affects; and `NewClusterState` returns once the
  NodeClasses the API server already holds are published. Each waits only
  when there's something to wait for: the stores hold the NodeClass, and the
  provider reports a set for its generation, not held, with no error and no
  observed generation behind it. A NodePool's write waits for no publish,
  since no NodeClass's publish depends on it. Otherwise a write returns once
  the stores hold it. A wait that times out names each NodeClass, its
  generation and `Published`. A spec of a publish
  that fails or lags sets the error or the observed generation through the
  setter, and asserts with `Eventually` or `Consistently` that the NodeClass
  stays unpublished.
- **`pkg/state`'s primitive specs and benchmarks drive stores through
  `statetest.Objects`**, fake informers filled with `Put` and `Remove` under a
  real overlay client: `Objects.Source(obj)` for one store, and
  `Objects.Client(cluster.Kinds(ctx)...)` as `cluster.New`'s client. A stale
  read that commits late, which no informer produces, is a primitive spec's
  direct commit of the stale object ("ObjectStore should keep the newer version
  when an older read commits late"). `pkg/cluster` and controller specs write through
  `env.Client`, concurrent writers included, as "NodeHealth should converge
  after concurrent changes", "NodePool Reservations Resources Concurrent
  reservers" and "CapacityQuota Concurrent reservers" do. The rule for an
  exception: a spec that writes what the API server can't produce, such as a
  stale version arriving late, a deletion undone or a UID kept across a
  recreation, or that starts from sources that never sync, which envtest can't
  produce, builds cluster state over `statetest.Objects` instead, as do
  benchmarks. Each exception is named here by its spec text:
  - the scheduling properties harness, which runs thousands of generated cases
    per run;
  - recounts in `pkg/cluster` of writes the API server can't produce: "NodePool
    should keep fields that match a recount of their definitions", whose
    writers set and clear a NodeClaim's deletion timestamp and keep each name's
    UID across recreations, and "NodePoolState Recount should match a recount
    of the latest version of each NodeClaim after every change", which delivers
    stale versions late;
  - sources that never sync: "should report how long cluster state has been
    unsynced while its stores are" in metrics/node, "Node stores should be at
    least as strongly synced as the List check once its stores sync with no
    unlaunched NodeClaims" in `pkg/cluster`, "should be synced only once every
    CapacityQuota that existed before it started is derived and counting" in
    `pkg/cluster`, and "doesn't back off when the CapacityQuotas haven't synced"
    in disruption's queue, both over `env.UnsyncedOverlay`, an overlay over the
    suite's cache whose CapacityQuota informer reports unsynced until the spec
    opens it;
  - the Node entry change counts in `pkg/cluster/node`, which follow the Node
    store's `Source` with `statetest.Notified`, with no overlay between: "DaemonOverhead should recompute no
    Node's overhead on a DaemonSet's status change", "DaemonOverhead should
    recompute no Node's overhead as a pod binds to it" and "DaemonOverhead
    should recompute only the compatible Nodes on a template change";
  - the benchmarks in `pkg/cluster` (`*_benchmark_test.go`, and the store
    memory benchmark in `nodestate_test.go`), the provisioning scheduling
    benchmarks that build cluster state through `emptyState`
    (`scheduling/sources_test.go`, used by `scheduling_benchmark_test.go`,
    `topology_bench_test.go` and `perf_fixtures_test.go`), and metrics'
    `bench_test.go`
    files.
- Drive an object store through its source, then assert on the target's `Get`,
  as `store_test.go` does.
- Cover moving between keys ("Derive should move contributions between keys"),
  an older version arriving after a newer one ("ObjectStore should keep the
  newer version when an older read commits late"), the dispatch ("Derive
  should dispatch Update, removing with the zero contribution"), `Derived` waiting for its object
  ("ObjectStore should hold Derived for a key until its object arrives"), and
  a join ("Join should put a Node's name on its NodeClaim's entry").
- Check a field against a recount of its sources after many concurrent changes,
  as "Derive should converge under concurrent changes" and "NodePool should
  keep fields that match a recount of their definitions" do.
- Check each contribution's laws with `statetest.ExpectContribution(GinkgoT(), ...)`.
- Check a removed `DeriveFrom` leaves nothing behind ("Derive should leave nothing
  behind in its target once removed"), and a closed store follows nothing and
  waits on no clock ("Close should stop following the source, the Derives into
  the store and its timers, and leave its entries"; "Close should drop every
  subscriber, so a Derive from it into another store stops updating"; "Close
  should leave no
  subscribers on the overlay and no timers on the clock" in `pkg/cluster`).
- Test a held-only field as the "Hold Set" specs do, such as "Hold Set should
  expire at its TTL, notifying the target's subscribers", and a `NewStore`
  store as "Store should hold an entry while it's fed or contributed to" does.
- Test reads as "Reader should deep-copy the object unless
  UnsafeDisableDeepCopy" does.
- Start a source on a workqueue and assert on what it queues, as "Store Source
  should enqueue only keys that appear, disappear, or whose narrowed fields
  change" does, and as each controller's Wakes spec does for its narrowed
  `Source` (disruption's "Wakes", "Termination Wakes" and "Hydration Wakes").
- Test holds as `hold_test.go` does: race reservers that create and delete
  objects against a recount of what objects and live holds count, and check
  that what the field counts stays within the limit and counts each source
  once. Collect a goroutine's
  failures and assert on them after it joins; a Gomega failure inside a
  goroutine holding a lock can hang the spec.
- Drive a Node's registration window as "Registering window" in
  `pkg/cluster` does.
