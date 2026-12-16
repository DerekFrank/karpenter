# Cluster State

`pkg/cluster` builds Karpenter's cluster state from the primitives in
`github.com/awslabs/operatorpkg/state`: its stores, derived fields, indexes,
permits, notes and handles. The primitives are used as they are; Karpenter
never changes them. Their rules (stores, `Deriver`s, subsets, versions,
selectors, contributions, permits and notes, reading, reacting, `statelint`
and the `state-gen` markers) are in operatorpkg's `state/AGENTS.md`; read it first.
This file holds only what is Karpenter's: where each kind's state lives, who
may write it, and how controllers start on it.

## Layout

- **`pkg/cluster/<kind>` holds one kind's state:** its entry types, its
  derived fields and the `Deriver`s that compute them, its index
  descriptors, the `Writers` of its permit and note fields, its handles, and
  its hydrators. Inside a subpackage, names drop
  the kind the package name carries: `Store`, `Entry`, `Derived`, `Reader`,
  `Index[V]`, `Fields` and `New`. `state-gen` writes the `Entry`, `Reader`,
  `Store` and `Fields` of a `+state:derived` kind in `zz_generated.state.go`.
  One run writes every package's: the `//go:generate` in the root
  `generate.go`, which `go generate ./...` runs. A package needs no directive
  of its own; its markers are enough.
- **The subpackages import each other in one order:** `pvc`; `pod`, whose
  `Volumes` read the PVCs' drivers; `daemonset`, which imports no `pvc`;
  `node`, which holds the CSINodes too and counts each Node's
  VolumeAttachments; `nodeclass`; `instancetype`, whose
  entries are a NodeClass's; `nodeclaim`, which reads both; `nodepool`, which
  counts the NodeClaims, and `cluster`, the cluster's entry, which imports no
  `nodepool`; `nodeoverlay` and `capacityquota`, which import neither each
  other. `pdb`, `volumeattachment`,
  `resourceslice` and `capacitybuffer` are leaves, which import no other kind,
  as is `lookup`. None imports `pkg/cluster`,
  and nothing in `pkg/cluster` imports `pkg/controllers`. depguard
  (`.golangci.yaml`, the `cluster*` rules) enforces the order.
- **`pkg/cluster/internal`** holds what several kinds share: `permits`
  (`PermitsExpiredTotal`, `CountExpiry`, `WithinLimits`, `Beyond`).
  `pkg/cluster/repair` holds the
  repair policy matcher, and `pkg/cluster/prediction` and
  `pkg/cluster/virtualpods` the prediction store and the CapacityBuffer
  virtual pods. The prediction store, `State.Predictions`, which `New` builds
  `WithPredictions`, reads a store of each prediction source's record
  (`prediction/internal/records`), which its `Writer`, the VPA feed's, feeds,
  and whose events the `pkg/controllers/vpa` publisher wakes on.
- **`pkg/cluster/lookup` reads the kinds no store holds**, by key, by
  namespace or by label selector, through the overlay client `New` is given:
  the scheduler's Namespaces, Services, ReplicationControllers, ReplicaSets,
  StatefulSets, ResourceClaims, DeviceClasses, PVCs, PersistentVolumes and
  StorageClasses, and the PodTemplates and workloads a CapacityBuffer
  resolves. `State.Lookup` is the one `Lookup`; a kind read on every change or
  every pass gets a store instead. `capacitybuffer.WorkloadSources` wakes a
  buffer on the PodTemplate or workload it names, the one informer watch
  outside a store.
- **`pkg/cluster` holds no kind of its own.** `state.go` wires the
  subpackages into `State`.
- **`cluster.State`** holds every kind's store, the `Writers` each store's
  builder returns (`NodePoolWriters`, `NodeClaimWriters`,
  `CapacityQuotaWriters`, `PodWriters`, `NodeOverlayWriters`; each NodeClass
  kind's are on its `nodeclass.Kind`), and the handles `New` builds:
  `Replicas`, of `NodePoolWriters.NodeClaims`, and `Adjustments`.
  The indexes other packages read are
  package-level descriptors in their kind's subpackage, read against its
  `Reader` (`nodeclaim.ByProviderID`, `node.ByProviderID`, `pod.ByNode`,
  `pod.ByBoundNamespace`, `pod.ByDaemonSet`, `pod.BySimulatedNodeClaim`).
  `cluster.New` builds it once, where the operator is wired
  (`kwok/main.go`), over an `overlay.Client` that overlays `cluster.Kinds`,
  and overlays the cloud provider's `GetSupportedNodeClasses` on it. A field
  whose value needs a controller's policy takes it as an option of `New`
  (`WithRepairPolicyMatcher`); without the option the
  field reads zero. `New` builds each store straight into its `State` field,
  each joining the one gate, which records it: `State.Close` is `Gate.Close`,
  which stops every store that joined, and the prediction store, which isn't
  a `state.Store`. A store whose kind isn't overlaid, behind a feature gate
  or `--ignore-dra-requests`, follows no source: it holds nothing, is synced,
  and does nothing as a runnable, so nothing about it is conditional.
- **No store exists outside `pkg/cluster` and its subpackages.** A controller
  builds no store, `Deriver`, `Issuer`, `Notetaker`, index descriptor or
  handle of its own, and adds no store to a manager. It may call a `pkg/cluster` function
  that builds one with its policy, from its `Register`.

## Writers

- **Hydrators live in `pkg/cluster` and make no API writes.** A hydrator is a
  controller that only fills a store, through its `Feed` or a type marked
  `//storelint:hydrator`, and lives in its kind's subpackage: the PVC driver
  controller in `pvc`, the NodeClass controller in `instancetype`, which
  hands the offering source each NodeClass, the
  NodeOverlay evaluation in `nodeoverlay`, the device allocation feed in
  `deviceallocation`, and the VPA prediction feed in `vpa`. Nothing in `pkg/cluster` writes to
  the API server, nor takes a `client.Client`, `client.Writer` or
  `*overlay.Client`; it reads through `*overlay.Source`, `client.Reader` and
  the cloud provider.
- **`pkg/controllers` never calls a hydrator's write API.** A controller that
  acts on what it reads, or writes to the API server, such as the
  CapacityQuota and NodeOverlay status controllers, lives in
  `pkg/controllers`, reads through Readers, writes objects through the
  client, and writes cluster state only through the handles of the `Writers`
  `cluster.State` gives it.
- **Each `+state:permits` field and each note field has one writer, built with
  its store.** A kind's `Derived` holds what a rebuild from the objects
  reproduces, and its permits; its notes are in its `Notes` struct, which the
  `+state:derived` marker's `notes=` names, read as `e.Notes.X`. A kind's
  builder builds one `Writers` struct beside its store: an `Issuer`
  (`state.IssuerOf`, with its `OnExpire`) for each permit field and a
  `Notetaker` (`state.NotetakerOf`, with `InvalidatedBy` where a note is
  computed from what its entry was) for each note field, attached with
  `WithIssuer` and `WithNotetaker`, and returns it with the store, such as
  `nodepool.New`'s `nodepool.Writers{Usage, NodeClaims, Disrupting,
  DriftBackoff, Registration}`. `cluster.State` carries them, and
  the operator's wiring passes each controller the writers it writes through,
  which it hands to the handle's constructor in the field's own subpackage,
  such as `nodeclaim.NewNomination(nodeClaims, clock, nodeClaimWriters.Nominated)` in the
  provisioner's constructor; any other code that writes the field goes
  through that handle. `State.Replicas` is built once, by `cluster.New`, since
  every writer of a NodePool's replicas shares it.
- **A permit is replaced by its source's real contribution once that isn't
  zero, so a permit field's contribution counts nothing until it counts what
  the permit stood in for.** A permit lives `Until` its deadline, which the
  handle computes from its clock (`PermitTTL` for replicas and disruptions),
  or until its source's object goes. A limit permit lasts until the NodeClaim
  liveness controller gives up on the launch: the lifecycle's
  `LaunchTimeout`, which the controllers' wiring passes as a
  `func() time.Duration` read at each use, from now as it's requested, and
  from `nodeclaim.LaunchStart`, the start liveness measures from, once
  `LaunchPermits.Hold` holds it for the created NodeClaim. Permits live in
  memory: `State.LaunchPermits` joins the startup gate last, with a pass that
  holds the limit permits of every NodeClaim the stores hold that hasn't
  launched and isn't deleting, without the limits' admit, so no limit check
  runs before a restarted replica counts them. It joins after the
  `"InstanceTypes"` and `"NodeOverlays"` hooks, and sizes each permit from
  the instance types of the NodeClaim's NodePool, read from the offering
  stores (`instancetype.NodePool`) while its NodeClass is Current, and as one
  `resources.Node` otherwise. So a NodeClaim's `LimitUsage` is nothing
  until it has a launched capacity, and its `Disrupting` nothing until its
  deletion mark or its reboot's `Rebooting` condition reaches the store: a
  NodeClaim deleted before it launches keeps its limit permit until it goes
  or the permit's deadline. What's published, such as a NodePool's
  `status.resources`, reads a field that isn't a permit field
  (`nodepool.Derived.Resources`, `capacityquota.Derived.Counted`), which
  counts an unlaunched NodeClaim as one `resources.Node`; a permit field
  less it is what's permitted (`Permitted`). A disruption permit counts its
  NodeClaim's not Ready node out (`Disrupting.NotReady`), as its own
  contribution will, so that it counts toward a budget once.
- **The handles and their writers:**
  - `nodepool.Deletion` (`RequestDeletionPermit`, then `DisruptionPermit.Mark`
    and `Surrender`) for the disruption queue: a permit of a node's
    disruption on its NodePool's `Disrupting`, against its budget
    (`nodepool.Deletion.RequestDisruptionPermit`), none for a NodeClaim that
    counts toward no budget, and its deletion mark, a permit on the
    NodeClaim's `Deleting` (`nodeclaim.Marks`).
  - `cluster.LaunchPermits` (`Usage.RequestPermit`, `Quotas.RequestPermit`,
    then `Hold`) for the provisioner: permits against the NodePools' resource
    limits and the CapacityQuotas', of `nodepool.Usage` and
    `capacityquota.Usage`.
  - `nodepool.Replicas` (`RequestPermits`, `RequestReplacementPermits`) for
    static provisioning and disruption: permits against a static NodePool's
    replicas and node limit.
  - `nodeclaim.Nomination` (`Nominate`) for the provisioner: a `Jot` of
    `true` on the NodeClaim's `Nominated`, `Since` the entry it read and
    `Until` the `NominationWindow` from now, refused for a NodeClaim that's
    `Deleting` or has moved by UID or `Deleting` since.
  - `nodeclaim.BufferPods` (`Replace`) for the provisioner: each NodeClaim's
    buffer pod count, replaced whole by each pass, zero clearing it.
  - `pod.Scheduling` (`Ack`, `MarkDecisions`, `MapToNodeClaims`), for the
    provisioner and the pod controller: `Jot`s on each pod's `Scheduling`
    (`SchedulingTimes`, each time first-wins) and `Placement` (replaced,
    keeping the first `SchedulableAt`), folded under the store's lock.
  - `nodepool.Registrations` (`Record`) for the NodeClaim lifecycle
    controller: a `Jot` of each outcome on its NodePool's `Registration`
    (`RegistrationRecord`, folded into the ring under the store's lock), which
    the registration health controller reads to set `NodeRegistrationHealthy`.
  - `nodepool.DriftBackoffs` (`Fail`, `Reset`) for disruption: `Jot`s of a
    `DriftFailure` on the NodePool's `DriftBackoff`, which escalates it only
    once its window has ended, and of the zero one, which resets it. Its
    readers compare `WindowUntil` with now; nothing expires it.
  - `nodeoverlay.Adjustments` (`Publish`) for the NodeOverlay evaluation: the
    overlays' adjustments and, in the same call, each NodeClass's
    `instancetype.Evaluation`, the `Shape` of its instance types the overlays
    were evaluated against. The evaluation also notes each NodeOverlay's
    `Validation`, through `nodeoverlay.Validations` of the `Writers.Validation`
    it's given, `Since` the entry it validated, refused once the NodeOverlay
    moved by UID or generation, which the NodeOverlay status controller reports.
  - `pod.Progresses` (`Record`) for the pod metrics: a `Jot` on each pod's
    `Progress`.

## Startup

- **Controllers in `pkg/controllers` start behind the state's gate.**
  `cluster.New` builds one `state.Gate` (operatorpkg's, see its
  `state/AGENTS.md`, Startup), and every kind's constructor takes it and
  passes it to `NewObjectStore`, so the gate waits on the stores in the
  order `New` builds them; a `NewStore` with a `Deriver` from one joins
  it too, and the instance type, offering and status stores, source stores
  of the provider's offering source (`state.NewSourceStore`), take it too.
  There's no list of stores to keep. After the stores, `New` adds the
  Karpenter hooks (`hydration.go`), each a `Gate.Await(name, pending)`, whose
  `pending` names what's still awaited, or "" once nothing is: `"PVCs"` for
  the PVC driver feed's initial list; `"DeviceAllocations"` without
  `--ignore-dra-requests`; `"Predictions"` with the `PredictionEnabled`
  feature gate; `"InstanceTypes"` until the offering source has resolved
  every NodeClass at its current UID and generation, Current or Failed
  (`instancetype.Resolved`); and, with the NodeOverlay feature gate,
  `"NodeOverlays"` for the evaluation of every Current NodeClass a NodePool
  references.
- **`cluster.State.RegisterHydrators` adds the shared stores to the manager
  and registers the hydrators** through `Gate.RegisterHydrators`, which adds
  each object or source store that joined the gate, once, and starts the hydrators at
  once. The controllers are registered only through
  `cluster.State.RegisterControllers`, which is `Gate.Register`: each starts
  once the state has hydrated. Nothing else calls a controller's `Register`
  or an operator's `WithControllers`, and nothing else adds a shared store
  to a manager.
- **Every wait is bounded by the manager's `CacheSyncTimeout`,** the
  offering source's included: a store or hook that isn't hydrated within
  it, such as a NodeClass the source can't resolve while the cloud provider
  hangs, fails the manager with an error naming it, so a replica that can't
  hydrate fails its rollout. Meanwhile the gate logs `waiting-on` whenever it
  changes, and every 10s. `karpenter_cluster_state_synced` reports the
  NodeClaim and Node stores' sync, which is one-way.
- **The CapacityQuota, NodeOverlay and CapacityBuffer stores are built
  whatever their feature gates**, as is the ResourceSlice store whatever
  `--ignore-dra-requests`, and follow their kinds only with them: without its gate a store
  holds nothing, and the CapacityQuotas' `Deriver`s count nothing. With
  it, the enforced quota is derived as the store applies each CapacityQuota,
  so the store is synced only once every quota is enforced and counting.
- **An unbounded condition is waited on in `Reconcile`, and woken on.**
  Disruption checks `NodeClaimsLaunched` and wakes on
  `cluster.LaunchedSource`; while a NodePool's NodeClass is
  `Pending` it wakes on `instancetype.ReadinessSource`. The provisioner is
  the exception: a hot loop, it checks both before batching and requeues
  a second later while either holds, leaving the batch's triggers armed.

## Reading

- **Read-only code takes `<kind>.Reader`**, the generated alias, such as
  `nodeclaim.Reader` or `pod.Reader`, never the kind's `*Store`, and names
  entries by the kind's `Entry`, never a spelled-out `state.Reader[...]` or
  `state.Entry[...]`.
- **A node's facts are read through its `NodeView`**
  (`nodeclaim.ViewOfNodeClaim(e, nodes)`, `nodeclaim.LinkedViewOfNodeClaim(e)`,
  `nodeclaim.ViewOfNode(e)`): outside
  `pkg/cluster`, never from a NodeClaim entry's `Derived.Linked.Node`, nor the
  `Labels`, `Spec.Taints`, `Status.Capacity` or `Status.Allocatable` of a
  `nodeclaim.Entry`'s or `node.Entry`'s `Object`. A NodeClaim's own spec and
  status, such as its `NodeClassRef` or conditions, are read from the
  entry's `Object`.
- **A managed node's view is two reads.** `ViewOfNodeClaim(e, nodes)` reads
  the NodeClaim's entry and Gets its linked Node's entry from the Node store
  for the usage, CSI drivers and daemon overhead, by UID
  (`nodeclaim.LinkedNodeEntry`, which repair reads the policy matches
  through). A reader of identity, labels, conditions or deletion takes
  `LinkedViewOfNodeClaim(e)`, which reads the NodeClaim's entry alone and has
  no usage. The two reads are from two commits: a linked Node the Node store
  no longer holds, gone or recreated under its name, makes the view
  `Relinking()`, read as in flight with no usage, until the link catches up:
  the scheduler's existing nodes, disruption's candidates and the node metrics
  skip it, and static deprovisioning counts its pods from the pod store.
- **An object a `pkg/cluster` value shares with a store is read-only**, such
  as `Derived.Linked.Node` or a `NodeView`'s `NodeClaim()` and `Node()`:
  write a `DeepCopy`.

## The node layout

- **A node's identity is its `nodeclaim.NodeKey{NodeClaim, Node}`.** A
  managed node keys by its NodeClaim's name from the moment the NodeClaim is
  created until its entry drops; an unmanaged node by its Node's name. The
  providerID is never a key: `nodeclaim.ByProviderID` indexes it.
- **NodeClaims are the managed nodes, launched or in flight.** A NodeClaim
  entry's `Derived.Linked` is the Node whose owner reference names it, by name
  and UID, and a reference to that Node's requirements, derived from the
  Node's object and requirements alone, so a pod binding to the Node writes
  nothing to the NodeClaim's entry. Everything else derived about the Node is
  on the Node's entry alone;
  `Deleting` is derived from its deletion timestamp or terminating instance
  and replaces the disruption queue's deletion marks, its permits;
  `Nominated` and `BufferPods` are note fields, in its `Notes`. `Launched`, `Registered`, `InFlight` and `Nominated` are
  functions of a `nodeclaim.Entry`. Karpenter notes nothing on unmanaged
  nodes.
- **Nodes are every Node.** A Node's `Derived` holds the usage of the pods
  bound to it, its CSINode's drivers, the count of its VolumeAttachments, its repair policy matches, its
  requirements, derived from its labels, and its `DaemonOverhead`, which the
  DaemonSets whose `Template` schedules to it contribute. An unmanaged Node
  has no owning NodeClaim and no `karpenter.sh/nodepool` label, and is read
  through `node.UnmanagedNodes`. From a Node to its NodeClaim, follow the
  owner reference (`node.OwnerNodeClaim`); code that starts from a Node
  without one finds its NodeClaim through `nodeclaim.ByProviderID`.
- **`NodeView` is the one definition of a node's facts:** labels and taints
  from the NodeClaim until the Node registers, capacity and allocatable until
  it initializes, and `Deleting`, which for a managed node follows its
  NodeClaim. `Complete()` is whether its labels are known, and
  `Requirements()` the Node's derived requirements once complete, its
  NodeClaim's `spec.requirements` before.
- **Cluster-wide values are the `cluster.TheCluster` entry's
  `cluster.Derived`**, in `pkg/cluster/cluster`, each a field with its own
  `Deriver`: `UnlaunchedNodeClaims`, and `LaunchedNodeClaims` and
  `UnmanagedNodes`, whose sum is the node metrics' node count
  (`cluster.Nodes`). There's no other single-number store.
- **A NodeClaim's cost is on its own entry** (`nodeclaim.Derived.Cost`),
  priced from its own labels, instance type, offering and NodeOverlays, so a
  NodePool's labels changed after launch don't reprice it. A NodePool's
  `Cost`, a `nodeclaim.Cost`, sums them, which balanced consolidation and the
  NodePool metrics read through `PerHour`.
- **A NodePool's entry sums its NodeClaims**, keyed by their NodePool label:
  `Usage`, `NodeClaims` and `Disrupting` are permit fields, since decisions
  admit against them. A decision on the NodeClaims that exist, such as a
  static NodePool's scale-down, reads `NodeClaims` `WithoutPermits()`, and
  wakes on a `Source` narrowed to it, which fires on its value with or
  without permits. What's published, `status.resources` and `status.nodes`,
  reads `Resources`, which isn't a permit field: `Usage` counts an unlaunched
  NodeClaim as nothing, and `Resources` as one `resources.Node`, as the
  status always has. `nodepool.Permitted` is `Usage` less `Resources`.
  `Disruption` counts the nodes toward the disruption budgets, and their
  NotReady ones, and `Disrupting` the disrupting ones, which the budget
  permits are on. `DriftBackoff` and `Registration` are note fields, in its
  `Notes`.
- **A resource list sums through `state.Resources`**, a pod's requests and
  limits into its Node's, a NodeClaim's capacity into its NodePool's and its
  quotas'. A NodePool's `Usage` and a quota's `Used` are one permitted
  contribution, `nodeclaim.LimitUsage`: a node's capacity and one
  `resources.Node` once it has a launched capacity, and nothing before or
  once it's deleting, so it replaces a permit once it counts. A NodePool's
  `Resources` and a quota's `Counted` count the same sources by
  `nodeclaim.NodeClaimStatusUsage`, an unlaunched NodeClaim as one
  `resources.Node`. Only their keys differ: a quota selects by `Quota.Selects` and counts unmanaged Nodes too.
- **A CapacityQuota's enforced quota is derived** (`capacityquota.Derived.Enforced`)
  from its spec, and its `Used` (a permit field, which
  `capacityquota.Permitted` reads less its `Counted`, as `nodepool.Permitted`
  does) and `Counted` from the NodeClaims and Nodes its selector selects
  (`Quota.Selects`), keyed by a `GenericSelector` so a quota's selector change
  counts in its own commit. `capacityquota.Usage.RequestPermit` requests permits
  against only the quotas enforced as it chooses them, skipping one not yet enforced,
  and refuses with a `NotSynced` `Refusal` one that was enforced as it chose
  it and isn't as it admits, which the provisioner returns as
  `ErrCapacityQuotasNotSynced`. The quota status controller
  (`pkg/controllers/capacityquota`) only reports it, as `SelectorValid`.

## The instance type layout

- **The stores are flat, NodePool → NodeClass → instance type → offering**,
  each under its own key (`instancetype.Key`, `instancetype.OfferingKey`),
  beside a status per NodeClass (`instancetype.Status`, keyed by its
  `v1.NodeClassReference`). `nodeclass.Stores` holds a plain object store per
  kind `GetSupportedNodeClasses` returns; no store notes anything on a
  NodeClass.
- **The provider computes and keeps, cluster state follows.** The cloud
  provider's `Offerings()` (`cloudprovider.OfferingSource`) is two
  `state.Source`s: `InstanceTypes()`, an entry per NodeClass and instance
  type, and `Statuses()`, a status per NodeClass, each notifying every key
  that changes once a read sees it. `instancetype.New` builds the instance
  type and status stores on them with `state.NewSourceStore`, and the
  offering store on the instance types' offerings; nothing else writes them.
  A source store applies each notified key's newest value synchronously, on
  the notifying goroutine, so a provider call that changes the source (an
  ICE from `Create`, a reservation consumed) returns only once cluster state
  holds the change. A NodeClass's `StatusDerived.Shape`, a Deriver from the
  instance types, moves when an instance type is added or dropped, or its
  requirements or an offering's requirements change; price and availability
  don't. A status whose `ObservedGeneration` lags its `Generation` reads
  `Failed`, as a failed resolution does.
- **The NodeClass controller (`instancetype.Controller`) only hands the
  source each NodeClass** (`Observe`, with the object, or nil once it's
  gone), on each NodeClass change, bounded by `instancetype.Timeout`. Nothing
  polls: a provider refreshes its own source when its own state changes.
- **A NodeClass is Current, Pending, Failed or Missing**
  (`instancetype.ReadinessOf`, `ReadinessOfNodePool`), the one helper every
  gated reader compares through: Pending until its status is at its UID and
  generation and, with the NodeOverlay gate, its `Evaluation` at its
  `Shape`. A Failed NodeClass keeps its last instance types. A pass that
  decides across NodePools waits on Pending (`instancetype.Awaiting`) without
  a `RequeueAfter`, waking on `instancetype.ReadinessSource`, and skips a
  NodePool whose NodeClass isn't Current.
- **NodeOverlays adjust at read time.** The NodeOverlay evaluation publishes
  each overlay's adjustments through `Adjustments`, which `Deriver`s carry
  onto the instance types' `CapacityOverlays` and the offerings'
  `PriceOverlays`; `instancetype.NodePool` resolves the ones a NodePool
  meets, highest weight first. A NodeClaim's `Cost` reads them, and the
  offering's price, with no wait on the evaluation.

## Lint

`hack/storelint` (`make verify`) checks Karpenter's layout with two rules,
beside operatorpkg's `statelint` (`readonly`, `derived`, `writers`, `wakes`
and `gate`), which it runs too, through statelint's `lint.Main`, so that
`derived`'s check of every `+state:derived` field's readers sees the whole
program:

- `boundary`: `pkg/cluster` owns the state and the API server's reads, and
  controllers own its writes. Only `pkg/cluster` and tests build a store, a
  `Deriver`, an `Issuer`, a `Notetaker` or an index; only `pkg/cluster`, `pkg/operator`, the wiring
  and `pkg/test` hold an API reader; only `pkg/cluster` and `pkg/test`
  construct a hydrator, a type marked `//storelint:hydrator`, which
  `pkg/controllers` never calls, nor a store's `Feed`; and `pkg/cluster` makes
  no API writes.
- `nodeview`: outside `pkg/cluster`, a node fact `NodeView` owns is read
  through the `NodeView`.

Its package doc describes each. A `pkg/cluster` builder a controller calls
from its `Register` with its policy is marked `//statelint:builder`, and
`cluster.New`, which builds the state where the operator is wired,
`//statelint:wiring`, for statelint's `gate`. It runs statelint with
`storelint.Shared`, which names the objects `pkg/cluster`'s values share with
a store (a field of one, a `NodeView`'s `NodeClaim()` or `Node()`, what a
`pkg/cluster` function returns) to statelint's `readonly`. What no lint needs to
check is checked at runtime: a store whose writers are wired wrong panics as
it's built, as does a second writer of a field, an unattached writer's use,
and a store's `List` with `MatchingFields`, `NewObjectStore` takes its gate, and `controllers.NewControllers` registers each controller
with a manager whose `GetClient`, `GetAPIReader`, `GetCache` and
`GetFieldIndexer` panic.

## Testing

- **Each spec builds its own cluster state** with
  `expectations.NewClusterState(ctx, env, cloudProvider, opts...)`, over
  `env.Overlay`, closed when the spec ends. `pkg/cluster`'s package-internal
  specs build it in `export_test.go`.
- **The controller under test gets `env.Overlay`; the suite writes through
  `env.Client`**, and `ExpectApplied` and friends wait until every store shows
  the write. A spec reconciles only the controller under test, and asserts
  what follows from a write with `Eventually`.
- **`NewClusterState` runs the NodeClass controller**, unless built with
  `WithoutInstanceTypeFeed()`, and a write of a NodeClass through
  `env.Client` returns once the offering source has resolved it. The fake
  provider's instance types change only through its setters
  (`SetInstanceTypes`, `SetInstanceTypesForNodeClass`, `SetErrorForNodeClass`,
  `SetObservedGeneration`, `ClearObservedGeneration`, `Reset`,
  `EmitInstanceTypeChange`, `HoldInstanceTypes`) and its `Create`'s
  `SetInsufficientCapacity` ICEs and reservations; each resolves the
  NodeClasses its source observed again, and returns once cluster state holds
  the change.
- **A spec on a shared fake clock** waits on a `test.NewClockView(env.Clock)`'s
  `HasWaiters`, which doesn't count cluster state's expiry timers.
- **`statetest.Objects` is for what the API server can't produce**, such as a
  stale version arriving late or a UID kept across a recreation, and for
  benchmarks and the scheduling properties harness; sources that never sync
  use `env.UnsyncedOverlay`. Everything else writes through `env.Client`.
