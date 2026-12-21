package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
)

func validateBaseURL(raw string) (string, error) {
	value := strings.TrimRight(strings.TrimSpace(raw), "/")
	if !strings.HasPrefix(value, "http://") && !strings.HasPrefix(value, "https://") {
		return "", errors.New("URL must use http:// or https://")
	}
	return value, nil
}

// HTTPPlacementSource reads the coordinator placement view over HTTP. It is a
// read-only adapter; it never opens coordinator metadata files or calls a
// mutation RPC. The view's observed_at/stale_ms freshness is enforced both here
// and by the route engine.
type HTTPPlacementSource struct {
	baseURL string
	token   string
	client  *http.Client
	refresh time.Duration
	now     func() time.Time

	mu        sync.Mutex
	cached    *PlacementView
	fetchedAt time.Time
}

// NewHTTPPlacementSource creates a read-only placement view client.
func NewHTTPPlacementSource(baseURL, token string, client *http.Client, refresh time.Duration) (*HTTPPlacementSource, error) {
	baseURL, err := validateBaseURL(baseURL)
	if err != nil {
		return nil, fmt.Errorf("placement URL: %w", err)
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("placement read token is required")
	}
	if client == nil {
		client = &http.Client{Timeout: 3 * time.Second}
	}
	if refresh <= 0 {
		refresh = 250 * time.Millisecond
	}
	return &HTTPPlacementSource{baseURL: baseURL, token: token, client: client, refresh: refresh, now: time.Now}, nil
}

// View fetches /v1/placement, using a short-TTL cache. A cached view is reused
// only while it is within the refresh interval and its own observed_at/stale_ms
// freshness bound. Fetch/validation failures fail closed.
func (source *HTTPPlacementSource) View(ctx context.Context) (PlacementView, error) {
	source.mu.Lock()
	defer source.mu.Unlock()
	now := source.now()
	if source.cached != nil {
		viewAge := now.Sub(time.UnixMilli(source.cached.ObservedAtMillis))
		if viewAge < 0 {
			viewAge = 0
		}
		if now.Sub(source.fetchedAt) < source.refresh && source.cached.StaleMillis > 0 &&
			viewAge <= time.Duration(source.cached.StaleMillis)*time.Millisecond {
			return clonePlacementView(*source.cached), nil
		}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.baseURL+"/v1/placement", nil)
	if err != nil {
		return PlacementView{}, fmt.Errorf("placement request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+source.token)
	request.Header.Set("Accept", "application/json")
	response, err := source.client.Do(request)
	if err != nil {
		return PlacementView{}, fmt.Errorf("placement view unavailable: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return PlacementView{}, fmt.Errorf("placement view HTTP %d", response.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 4<<20))
	decoder.DisallowUnknownFields()
	var view PlacementView
	if err := decoder.Decode(&view); err != nil {
		return PlacementView{}, fmt.Errorf("decode placement view: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return PlacementView{}, errors.New("placement view returned multiple JSON values")
	}
	if _, err := ValidatePlacementView(view, now); err != nil {
		return PlacementView{}, err
	}
	source.cached = &view
	source.fetchedAt = now
	return clonePlacementView(view), nil
}

func clonePlacementView(view PlacementView) PlacementView {
	copy := view
	copy.Units = append([]UnitFootprint(nil), view.Units...)
	for index := range copy.Units {
		copy.Units[index].ExtraFootprints = append([]FootprintCenter(nil), view.Units[index].ExtraFootprints...)
	}
	copy.Placements = append([]PlacementRecord(nil), view.Placements...)
	return copy
}

// HTTPPlayerDataReader reads the authority's read-only player/session
// projection over HTTP. The endpoint must expose the same QueryPlayerData
// semantics (record metadata, live session owner/epoch/state) without snapshot
// bytes. It never opens the player-session bbolt store.
type HTTPPlayerDataReader struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewHTTPPlayerDataReader creates a read-only player projection client.
func NewHTTPPlayerDataReader(baseURL, token string, client *http.Client) (*HTTPPlayerDataReader, error) {
	baseURL, err := validateBaseURL(baseURL)
	if err != nil {
		return nil, fmt.Errorf("player projection URL: %w", err)
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("player projection read token is required")
	}
	if client == nil {
		client = &http.Client{Timeout: 3 * time.Second}
	}
	return &HTTPPlayerDataReader{baseURL: baseURL, token: token, client: client}, nil
}

type playerProjectionRecord struct {
	PlayerUUID       string `json:"player_uuid"`
	Version          uint64 `json:"version"`
	SourceNodeID     string `json:"source_node_id"`
	OwnerNodeID      string `json:"owner_node_id"`
	SessionEpoch     uint64 `json:"session_epoch"`
	SnapshotChecksum string `json:"snapshot_checksum"`
	SnapshotSize     int64  `json:"snapshot_size"`
	RegionWorld      string `json:"region_world"`
	RegionX          int    `json:"region_x"`
	RegionZ          int    `json:"region_z"`
}

var (
	// ErrInvalidPlayerProjection means the read-only player/session projection is
	// malformed or missing required freshness metadata.
	ErrInvalidPlayerProjection = errors.New("invalid player projection")
	// ErrPlayerProjectionStale means the player/session projection exceeded its
	// observed_at_ms/stale_ms freshness bound.
	ErrPlayerProjectionStale = errors.New("player projection is stale")
)

type playerProjection struct {
	SchemaVersion    int                     `json:"schema_version"`
	PlayerUUID       string                  `json:"player_uuid"`
	Found            bool                    `json:"found"`
	Record           *playerProjectionRecord `json:"record,omitempty"`
	Session          *SessionProjection      `json:"session,omitempty"`
	ObservedAtMillis int64                   `json:"observed_at_ms"`
	StaleMillis      int64                   `json:"stale_ms"`
}

// validatePlayerProjectionFreshness enforces the same fail-closed observed_at /
// stale_ms contract as the placement view. observed_at_ms and stale_ms are
// required, future timestamps beyond a small skew are rejected, and an expired
// projection can never be used to generate ready=true.
func validatePlayerProjectionFreshness(projection playerProjection, now time.Time) error {
	if projection.ObservedAtMillis <= 0 {
		return fmt.Errorf("%w: observed_at_ms is required", ErrInvalidPlayerProjection)
	}
	if projection.StaleMillis < MinStaleMillis || projection.StaleMillis > MaxStaleMillis {
		return fmt.Errorf("%w: stale_ms must be %d..%d", ErrInvalidPlayerProjection, MinStaleMillis, MaxStaleMillis)
	}
	observedAt := time.UnixMilli(projection.ObservedAtMillis)
	if now.Add(5 * time.Second).Before(observedAt) {
		return fmt.Errorf("%w: observed_at_ms is in the future", ErrInvalidPlayerProjection)
	}
	age := now.Sub(observedAt)
	if age < 0 {
		age = 0
	}
	if age > time.Duration(projection.StaleMillis)*time.Millisecond {
		return fmt.Errorf("%w: age=%dms stale_ms=%d", ErrPlayerProjectionStale, age.Milliseconds(), projection.StaleMillis)
	}
	return nil
}

// QueryPlayerData performs GET /v1/players/{uuid}. A 404 or found=false maps to
// session.ErrNotFound. The response player_uuid, schema and session shape are
// validated fail-closed.
func (reader *HTTPPlayerDataReader) QueryPlayerData(ctx context.Context, playerUUID string) (session.PlayerDataQuery, error) {
	if !IsUUID(playerUUID) {
		return session.PlayerDataQuery{}, ErrInvalidPlayerUUID
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		reader.baseURL+"/v1/players/"+playerUUID, nil)
	if err != nil {
		return session.PlayerDataQuery{}, fmt.Errorf("player projection request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+reader.token)
	request.Header.Set("Accept", "application/json")
	response, err := reader.client.Do(request)
	if err != nil {
		return session.PlayerDataQuery{}, fmt.Errorf("player projection unavailable: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return session.PlayerDataQuery{}, session.ErrNotFound
	}
	if response.StatusCode != http.StatusOK {
		return session.PlayerDataQuery{}, fmt.Errorf("player projection HTTP %d", response.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 1<<20))
	decoder.DisallowUnknownFields()
	var projection playerProjection
	if err := decoder.Decode(&projection); err != nil {
		return session.PlayerDataQuery{}, fmt.Errorf("decode player projection: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return session.PlayerDataQuery{}, errors.New("player projection returned multiple JSON values")
	}
	if projection.SchemaVersion != 1 || projection.PlayerUUID != playerUUID {
		return session.PlayerDataQuery{}, fmt.Errorf("%w: schema/UUID mismatch", ErrInvalidPlayerProjection)
	}
	if err := validatePlayerProjectionFreshness(projection, time.Now()); err != nil {
		return session.PlayerDataQuery{}, err
	}
	if !projection.Found {
		return session.PlayerDataQuery{}, session.ErrNotFound
	}
	if projection.Record == nil || projection.Record.PlayerUUID != playerUUID {
		return session.PlayerDataQuery{}, errors.New("player projection record missing or UUID mismatch")
	}
	result := session.PlayerDataQuery{
		Record: session.PlayerDataRecord{
			PlayerUUID:       projection.Record.PlayerUUID,
			Version:          projection.Record.Version,
			SourceNodeID:     projection.Record.SourceNodeID,
			OwnerNodeID:      projection.Record.OwnerNodeID,
			SessionEpoch:     projection.Record.SessionEpoch,
			SnapshotChecksum: projection.Record.SnapshotChecksum,
			SnapshotSize:     projection.Record.SnapshotSize,
			RegionWorld:      projection.Record.RegionWorld,
			RegionX:          projection.Record.RegionX,
			RegionZ:          projection.Record.RegionZ,
		},
	}
	if projection.Session != nil && projection.Session.Present {
		if !IsNodeID(projection.Session.OwnerNodeID) || projection.Session.SessionEpoch == 0 || projection.Session.State == "" {
			return session.PlayerDataQuery{}, errors.New("player projection session is incomplete")
		}
		result.HasSession = true
		result.Session = session.Record{
			PlayerUUID:   playerUUID,
			OwnerNodeID:  projection.Session.OwnerNodeID,
			State:        session.State(projection.Session.State),
			SessionEpoch: projection.Session.SessionEpoch,
		}
	}
	return result, nil
}

var _ PlacementSource = (*HTTPPlacementSource)(nil)
var _ PlayerDataReader = (*HTTPPlayerDataReader)(nil)
