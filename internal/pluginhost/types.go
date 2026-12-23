// Package pluginhost is the B1 W7 lab plugin host. It implements the t82
// multi-node contract for manifest consistency, owner-routed events/commands,
// a single global-service leader, and read-only region/entity scheduler
// bridges. It does not load real Bukkit/Folia JARs, does not own leases or
// ownership state, and never falls back to per-node sync execution of
// unsupported plugins or to a single-active world.
package pluginhost

import (
	"context"
	"errors"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

const (
	ManifestSchemaV1 = "v1"

	DeploymentAllNodes          = "all-nodes"
	DeploymentGlobalServiceOnly = "global-service-only"
	DeploymentSingleOwner       = "single-owner-restricted"

	CapabilityRegionEvents    = "region-events"
	CapabilityEntityEvents    = "entity-events"
	CapabilityPlayerEvents    = "player-events"
	CapabilityCommands        = "commands"
	CapabilityRegionScheduler = "region-scheduler"
	CapabilityEntityScheduler = "entity-scheduler"
	CapabilityGlobalService   = "global-service"
	CapabilityExternalStorage = "external-storage"
)

var (
	ErrManifestInvalid         = errors.New("plugin manifest is invalid")
	ErrManifestMismatch        = errors.New("plugin manifests/config differ across nodes")
	ErrUnsupportedInSync       = errors.New("unsupported plugin sync fallback is disabled in multi-node mode")
	ErrPluginNotFound          = errors.New("plugin is not registered on this host")
	ErrPluginExists            = errors.New("plugin is already registered on this host")
	ErrCapabilityMissing       = errors.New("plugin did not declare required capability")
	ErrUnsupportedHandler      = errors.New("plugin does not implement the required handler")
	ErrUnsupportedEvent        = errors.New("event is not declared by plugin manifest")
	ErrUnsupportedCommand      = errors.New("command is not declared by plugin manifest")
	ErrUnsupportedGlobalAction = errors.New("global action is not declared by plugin manifest")
	ErrUnsupportedDeployment   = errors.New("event/command is not allowed by plugin deployment mode")
	ErrNotOwner                = errors.New("this node does not own the target")
	ErrNotActive               = errors.New("route target is not active/ready")
	ErrNoOwner                 = errors.New("no ownership for target")
	ErrAmbiguousOwner          = errors.New("target resolves to multiple owners")
	ErrStaleOwner              = errors.New("expected owner node/unit is stale")
	ErrStaleEpoch              = errors.New("expected ownership epoch/authority version is stale")
	ErrInvalidTarget           = errors.New("target is invalid for this operation")
	ErrInvalidDelivery         = errors.New("delivery id/name/plugin is invalid")
	ErrDeliveryInProgress      = errors.New("delivery is already in progress")
	ErrDeliveryFailed          = errors.New("delivery previously failed; no automatic replay")
	ErrDeliveryConflict        = errors.New("delivery id is owned by a different node/epoch")
	ErrLedgerUnavailable       = errors.New("delivery ledger unavailable")
	ErrHandlerPanic            = errors.New("plugin handler panicked")
	ErrNotLeader               = errors.New("this host is not the global-service leader")
	ErrLeaderUnavailable       = errors.New("global-service leader store unavailable")
	ErrFenced                  = errors.New("global-service leader term was fenced")
	ErrNotGlobalRole           = errors.New("plugin has no matching global-service role")
	ErrInvalidTask             = errors.New("scheduler task is invalid")
)

type Dependency struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Manifest is the t82 plugin compatibility/lifecycle declaration. It is
// intentionally explicit: deployment mode, global role, capabilities, schema,
// dependencies, artifact hash and external-storage declaration are all
// validated before registration.
type Manifest struct {
	Schema               string       `json:"schema"`
	Name                 string       `json:"name"`
	Version              string       `json:"version"`
	ArtifactSHA256       string       `json:"artifact_sha256"`
	UpstreamSupport      string       `json:"upstream_support"`
	FoliaSupported       bool         `json:"folia_supported"`
	Dependencies         []Dependency `json:"dependencies,omitempty"`
	SchemaVersion        string       `json:"schema_version"`
	ExternalStorage      string       `json:"external_storage"`
	Capabilities         []string     `json:"capabilities"`
	DeploymentMode       string       `json:"deployment_mode"`
	AllowedOwner         string       `json:"allowed_owner,omitempty"`
	GlobalServiceRole    string       `json:"global_service_role,omitempty"`
	Events               []string     `json:"events,omitempty"`
	Commands             []string     `json:"commands,omitempty"`
	GlobalActions        []string     `json:"global_actions,omitempty"`
	Network              []string     `json:"network,omitempty"`
	RunUnsupportedInSync bool         `json:"run_unsupported_in_sync"`
}

type NodeManifest struct {
	NodeID     string     `json:"node_id"`
	ConfigHash string     `json:"config_hash"`
	Plugins    []Manifest `json:"plugins"`
}

type TargetKind string

const (
	TargetRegion TargetKind = "region"
	TargetPlayer TargetKind = "player"
	TargetEntity TargetKind = "entity"
)

// Target identifies the ownership scope. Region coordinates use the W1/W2
// Region shape; Target.Kind is required (0,0 is a valid region).
type Target struct {
	Kind     TargetKind           `json:"kind"`
	World    string               `json:"world,omitempty"`
	Region   unitauthority.Region `json:"region,omitempty"`
	PlayerID string               `json:"player_id,omitempty"`
	EntityID string               `json:"entity_id,omitempty"`
}

// Owner is the read-only ownership projection resolved from W1/W2.
type Owner struct {
	NodeID           string               `json:"node_id"`
	UnitID           string               `json:"unit_id"`
	World            string               `json:"world,omitempty"`
	Region           unitauthority.Region `json:"region,omitempty"`
	PlayerID         string               `json:"player_id,omitempty"`
	EntityID         string               `json:"entity_id,omitempty"`
	OwnershipEpoch   uint64               `json:"ownership_epoch"`
	AuthorityVersion uint64               `json:"authority_version"`
	RouteVersion     uint64               `json:"route_version,omitempty"`
}

// OwnerExpectation fences a delivery against a previously observed owner/epoch.
// Zero fields are wildcards.
type OwnerExpectation struct {
	NodeID           string
	UnitID           string
	OwnershipEpoch   uint64
	AuthorityVersion uint64
}

type Event struct {
	Plugin     string            `json:"plugin"`
	DeliveryID string            `json:"delivery_id"`
	Name       string            `json:"name"`
	Target     Target            `json:"target"`
	Expected   *OwnerExpectation `json:"expected,omitempty"`
	Payload    map[string]string `json:"payload,omitempty"`
}

type Command struct {
	Plugin     string            `json:"plugin"`
	DeliveryID string            `json:"delivery_id"`
	Name       string            `json:"name"`
	Target     Target            `json:"target"`
	Expected   *OwnerExpectation `json:"expected,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Payload    map[string]string `json:"payload,omitempty"`
}

type SchedulerTask struct {
	Plugin     string            `json:"plugin"`
	DeliveryID string            `json:"delivery_id"`
	Name       string            `json:"name"`
	Target     Target            `json:"target"`
	Expected   *OwnerExpectation `json:"expected,omitempty"`
	Payload    map[string]string `json:"payload,omitempty"`
}

// GlobalRequest is a global-service action. Only the current leader host with
// the matching manifest role executes it.
type GlobalRequest struct {
	Plugin       string            `json:"plugin"`
	DeliveryID   string            `json:"delivery_id"`
	Service      string            `json:"service"`
	Action       string            `json:"action"`
	ExpectedTerm uint64            `json:"expected_term,omitempty"`
	Payload      map[string]string `json:"payload,omitempty"`
}

// OwnerContext is the read-only context handed to owner-scoped handlers and
// scheduler tasks. There are deliberately no ownership/region/entity write
// methods on it; plugins cannot bypass Loom fences through this host.
type OwnerContext struct {
	Owner      Owner
	Plugin     string
	DeliveryID string
	ReadOnly   bool
}

type GlobalContext struct {
	Plugin     string
	DeliveryID string
	Service    string
	NodeID     string
	Term       uint64
	ReadOnly   bool
}

type DeliveryResult struct {
	Plugin     string `json:"plugin"`
	DeliveryID string `json:"delivery_id"`
	Owner      Owner  `json:"owner"`
	Duplicate  bool   `json:"duplicate"`
	Result     string `json:"result,omitempty"`
}

// HostEvent is local observability evidence; it never carries secrets/payloads.
type HostEvent struct {
	At         time.Time `json:"at"`
	Kind       string    `json:"kind"`
	Action     string    `json:"action"`
	Plugin     string    `json:"plugin,omitempty"`
	DeliveryID string    `json:"delivery_id,omitempty"`
	NodeID     string    `json:"node_id,omitempty"`
	UnitID     string    `json:"unit_id,omitempty"`
	Epoch      uint64    `json:"epoch,omitempty"`
	Reason     string    `json:"reason,omitempty"`
}

type HostConfig struct {
	NodeID     string
	ConfigHash string
}

// Plugin is the base plugin identity; handlers are optional interfaces so a
// manifest can legitimately declare only the capabilities it implements.
type Plugin interface{ Manifest() Manifest }

type EventHandler interface {
	HandleEvent(context.Context, OwnerContext, Event) (string, error)
}
type CommandHandler interface {
	HandleCommand(context.Context, OwnerContext, Command) (string, error)
}
type RegionTaskHandler interface {
	HandleRegionTask(context.Context, OwnerContext, SchedulerTask) (string, error)
}
type EntityTaskHandler interface {
	HandleEntityTask(context.Context, OwnerContext, SchedulerTask) (string, error)
}
type GlobalHandler interface {
	HandleGlobal(context.Context, GlobalContext, GlobalRequest) (string, error)
}

type OwnershipSource interface {
	ResolveRegion(world string, region unitauthority.Region) (Owner, error)
	ResolvePlayer(playerID string) (Owner, error)
	ResolveEntity(entityID string) (Owner, error)
}

type DeliveryStatus string

const (
	DeliveryRunning DeliveryStatus = "running"
	DeliveryDone    DeliveryStatus = "done"
	DeliveryFailed  DeliveryStatus = "failed"
)

type DeliveryRecord struct {
	Key              string         `json:"key"`
	Plugin           string         `json:"plugin"`
	ManifestVersion  string         `json:"manifest_version"`
	DeliveryID       string         `json:"delivery_id"`
	Kind             string         `json:"kind"`
	NodeID           string         `json:"node_id"`
	UnitID           string         `json:"unit_id,omitempty"`
	OwnershipEpoch   uint64         `json:"ownership_epoch,omitempty"`
	AuthorityVersion uint64         `json:"authority_version,omitempty"`
	Status           DeliveryStatus `json:"status"`
	Result           string         `json:"result,omitempty"`
	Error            string         `json:"error,omitempty"`
}

type DeliveryLedger interface {
	Begin(ctx context.Context, rec DeliveryRecord) (DeliveryRecord, bool, error)
	Complete(ctx context.Context, key, result string) error
	Fail(ctx context.Context, key, errMsg string) error
}

type LeaderLease struct {
	Service   string    `json:"service"`
	Node      string    `json:"node"`
	Term      uint64    `json:"term"`
	ExpiresAt time.Time `json:"expires_at"`
}

type LeaderStore interface {
	Acquire(ctx context.Context, service, node string, ttl time.Duration) (LeaderLease, error)
	Renew(ctx context.Context, service, node string, term uint64, ttl time.Duration) (LeaderLease, error)
	Current(ctx context.Context, service string) (LeaderLease, error)
	Release(ctx context.Context, service, node string, term uint64) error
}
