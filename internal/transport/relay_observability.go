package transport

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
)

// defaultRelayRefusalLogInterval bounds how often a rejected reservation request
// emits a log line. The counters still record every rejection.
const defaultRelayRefusalLogInterval = 5 * time.Second

// RelayLimits is the effective resource policy of a running relay service.
// Durations are marshalled as Go duration strings so startup JSON and operator
// logs stay readable.
type RelayLimits struct {
	LimitDuration         time.Duration `json:"-"`
	LimitBytes            int64         `json:"limit_bytes"`
	ReservationTTL        time.Duration `json:"-"`
	MaxReservations       int           `json:"max_reservations"`
	MaxReservationsPerIP  int           `json:"max_reservations_per_ip"`
	MaxReservationsPerASN int           `json:"max_reservations_per_asn"`
	// MaxReservationsPerPeerConfigured is the requested per-peer value.
	// MaxReservationsPerPeerEffective is what go-libp2p can actually enforce:
	// circuit relay v2 replaces a peer's reservation on refresh, so a peer
	// never holds more than one reservation regardless of the configured value.
	MaxReservationsPerPeerConfigured int `json:"max_reservations_per_peer_configured"`
	MaxReservationsPerPeerEffective  int `json:"max_reservations_per_peer_effective"`
	MaxCircuits                      int `json:"max_circuits"`
	BufferSize                       int `json:"buffer_size"`
}

// MarshalJSON renders durations as strings without exposing addresses.
func (limits RelayLimits) MarshalJSON() ([]byte, error) {
	type wire struct {
		LimitDuration                    string `json:"limit_duration"`
		LimitBytes                       int64  `json:"limit_bytes"`
		ReservationTTL                   string `json:"reservation_ttl"`
		MaxReservations                  int    `json:"max_reservations"`
		MaxReservationsPerIP             int    `json:"max_reservations_per_ip"`
		MaxReservationsPerASN            int    `json:"max_reservations_per_asn"`
		MaxReservationsPerPeerConfigured int    `json:"max_reservations_per_peer_configured"`
		MaxReservationsPerPeerEffective  int    `json:"max_reservations_per_peer_effective"`
		MaxCircuits                      int    `json:"max_circuits"`
		BufferSize                       int    `json:"buffer_size"`
	}
	return json.Marshal(wire{
		LimitDuration:                    limits.LimitDuration.String(),
		LimitBytes:                       limits.LimitBytes,
		ReservationTTL:                   limits.ReservationTTL.String(),
		MaxReservations:                  limits.MaxReservations,
		MaxReservationsPerIP:             limits.MaxReservationsPerIP,
		MaxReservationsPerASN:            limits.MaxReservationsPerASN,
		MaxReservationsPerPeerConfigured: limits.MaxReservationsPerPeerConfigured,
		MaxReservationsPerPeerEffective:  limits.MaxReservationsPerPeerEffective,
		MaxCircuits:                      limits.MaxCircuits,
		BufferSize:                       limits.BufferSize,
	})
}

// fields renders the limits as address-free key=value pairs for logs.
func (limits RelayLimits) fields() string {
	return strings.Join([]string{
		fmt.Sprintf("max_reservations=%d", limits.MaxReservations),
		fmt.Sprintf("max_reservations_per_ip=%d", limits.MaxReservationsPerIP),
		fmt.Sprintf("max_reservations_per_asn=%d", limits.MaxReservationsPerASN),
		fmt.Sprintf("max_reservations_per_peer_configured=%d", limits.MaxReservationsPerPeerConfigured),
		fmt.Sprintf("max_reservations_per_peer_effective=%d", limits.MaxReservationsPerPeerEffective),
		fmt.Sprintf("reservation_ttl=%s", limits.ReservationTTL),
		fmt.Sprintf("max_circuits=%d", limits.MaxCircuits),
		fmt.Sprintf("limit_duration=%s", limits.LimitDuration),
		fmt.Sprintf("limit_bytes=%d", limits.LimitBytes),
	}, " ")
}

// RelayStatus is a point-in-time snapshot of relay service observability
// counters. It deliberately contains only counts and effective limits, never
// peer IDs, IP addresses or multiaddresses.
type RelayStatus struct {
	Enabled                            bool        `json:"enabled"`
	Limits                             RelayLimits `json:"limits"`
	ActiveReservations                 int64       `json:"active_reservations"`
	ReservationsOpenedTotal            int64       `json:"reservations_opened_total"`
	ReservationsRenewedTotal           int64       `json:"reservations_renewed_total"`
	ReservationsClosedTotal            int64       `json:"reservations_closed_total"`
	ReservationRequestsOK              int64       `json:"reservation_requests_ok"`
	ReservationRequestsRejected        int64       `json:"reservation_requests_rejected"`
	ReservationRequestsError           int64       `json:"reservation_requests_error"`
	ReservationRejectionsConstraint    int64       `json:"reservation_rejections_constraint"`
	ReservationRejectionsResourceLimit int64       `json:"reservation_rejections_resource_limit"`
	ReservationRejectionsPermission    int64       `json:"reservation_rejections_permission_denied"`
	ReservationRejectionsOther         int64       `json:"reservation_rejections_other"`
	ConnectionsOpenedTotal             int64       `json:"connections_opened_total"`
	ConnectionsClosedTotal             int64       `json:"connections_closed_total"`
	ConnectionRequestsOK               int64       `json:"connection_requests_ok"`
	ConnectionRequestsRejected         int64       `json:"connection_requests_rejected"`
	ConnectionRequestsError            int64       `json:"connection_requests_error"`
	BytesTransferredTotal              int64       `json:"bytes_transferred_total"`
}

// String renders a stable, address-free status line for periodic logs.
func (status RelayStatus) String() string {
	return strings.Join([]string{
		fmt.Sprintf("enabled=%t", status.Enabled),
		fmt.Sprintf("active_reservations=%d", status.ActiveReservations),
		fmt.Sprintf("reservations_opened_total=%d", status.ReservationsOpenedTotal),
		fmt.Sprintf("reservations_renewed_total=%d", status.ReservationsRenewedTotal),
		fmt.Sprintf("reservations_closed_total=%d", status.ReservationsClosedTotal),
		fmt.Sprintf("reservation_requests_ok=%d", status.ReservationRequestsOK),
		fmt.Sprintf("reservation_requests_rejected=%d", status.ReservationRequestsRejected),
		fmt.Sprintf("reservation_requests_error=%d", status.ReservationRequestsError),
		fmt.Sprintf("reservation_rejections_constraint=%d", status.ReservationRejectionsConstraint),
		fmt.Sprintf("reservation_rejections_resource_limit=%d", status.ReservationRejectionsResourceLimit),
		fmt.Sprintf("reservation_rejections_permission_denied=%d", status.ReservationRejectionsPermission),
		fmt.Sprintf("reservation_rejections_other=%d", status.ReservationRejectionsOther),
		fmt.Sprintf("connections_opened_total=%d", status.ConnectionsOpenedTotal),
		fmt.Sprintf("connections_closed_total=%d", status.ConnectionsClosedTotal),
		fmt.Sprintf("connection_requests_ok=%d", status.ConnectionRequestsOK),
		fmt.Sprintf("connection_requests_rejected=%d", status.ConnectionRequestsRejected),
		fmt.Sprintf("connection_requests_error=%d", status.ConnectionRequestsError),
		fmt.Sprintf("bytes_transferred_total=%d", status.BytesTransferredTotal),
		"limits{" + status.Limits.fields() + "}",
	}, " ")
}

// relayMetrics implements relayv2.MetricsTracer and backs RelayStatus.
type relayMetrics struct {
	limits RelayLimits

	refusalLogMu       sync.Mutex
	lastRefusalLog     time.Time
	suppressedRefusals int64
	refusalLogInterval time.Duration
	now                func() time.Time
	logf               func(string, ...any)

	enabled                     atomic.Bool
	activeReservations          atomic.Int64
	reservationsOpened          atomic.Int64
	reservationsRenewed         atomic.Int64
	reservationsClosed          atomic.Int64
	reservationRequestsOK       atomic.Int64
	reservationRequestsRejected atomic.Int64
	reservationRequestsError    atomic.Int64
	reservationRefused          atomic.Int64
	reservationResourceLimit    atomic.Int64
	reservationPermissionDenied atomic.Int64
	reservationRejectedOther    atomic.Int64
	connectionsOpened           atomic.Int64
	connectionsClosed           atomic.Int64
	connectionRequestsOK        atomic.Int64
	connectionRequestsRejected  atomic.Int64
	connectionRequestsError     atomic.Int64
	bytesTransferred            atomic.Int64
}

var _ relayv2.MetricsTracer = (*relayMetrics)(nil)

func newRelayMetrics(limits RelayLimits) *relayMetrics {
	return &relayMetrics{
		limits:             limits,
		refusalLogInterval: defaultRelayRefusalLogInterval,
		now:                time.Now,
		logf:               log.Printf,
	}
}

func (metrics *relayMetrics) RelayStatus(enabled bool) { metrics.enabled.Store(enabled) }

func (metrics *relayMetrics) ConnectionOpened() { metrics.connectionsOpened.Add(1) }

func (metrics *relayMetrics) ConnectionClosed(time.Duration) { metrics.connectionsClosed.Add(1) }

func (metrics *relayMetrics) ConnectionRequestHandled(status pbv2.Status) {
	switch status {
	case pbv2.Status_OK:
		metrics.connectionRequestsOK.Add(1)
	case pbv2.Status_RESERVATION_REFUSED, pbv2.Status_RESOURCE_LIMIT_EXCEEDED, pbv2.Status_PERMISSION_DENIED,
		pbv2.Status_NO_RESERVATION, pbv2.Status_MALFORMED_MESSAGE:
		metrics.connectionRequestsRejected.Add(1)
	default:
		metrics.connectionRequestsError.Add(1)
	}
}

func (metrics *relayMetrics) ReservationAllowed(isRenewal bool) {
	if isRenewal {
		metrics.reservationsRenewed.Add(1)
		return
	}
	metrics.reservationsOpened.Add(1)
	metrics.activeReservations.Add(1)
}

func (metrics *relayMetrics) ReservationClosed(cnt int) {
	if cnt <= 0 {
		return
	}
	metrics.reservationsClosed.Add(int64(cnt))
	for {
		current := metrics.activeReservations.Load()
		next := current - int64(cnt)
		if next < 0 {
			next = 0
		}
		if metrics.activeReservations.CompareAndSwap(current, next) {
			return
		}
	}
}

func (metrics *relayMetrics) ReservationRequestHandled(status pbv2.Status) {
	switch status {
	case pbv2.Status_OK:
		metrics.reservationRequestsOK.Add(1)
	case pbv2.Status_RESERVATION_REFUSED:
		// go-libp2p collapses the total, per-IP and per-ASN reservation
		// constraints into RESERVATION_REFUSED.
		metrics.reservationRequestsRejected.Add(1)
		metrics.reservationRefused.Add(1)
	case pbv2.Status_RESOURCE_LIMIT_EXCEEDED:
		metrics.reservationRequestsRejected.Add(1)
		metrics.reservationResourceLimit.Add(1)
	case pbv2.Status_PERMISSION_DENIED:
		metrics.reservationRequestsRejected.Add(1)
		metrics.reservationPermissionDenied.Add(1)
	case pbv2.Status_NO_RESERVATION, pbv2.Status_MALFORMED_MESSAGE:
		metrics.reservationRequestsRejected.Add(1)
		metrics.reservationRejectedOther.Add(1)
	default:
		metrics.reservationRequestsError.Add(1)
	}
	if status != pbv2.Status_OK {
		metrics.logRefusal(status)
	}
}

// relayStatusCategory maps a relay status to an address-free category. The
// reservation constraint status (RESERVATION_REFUSED) is shared by the total,
// per-IP and per-ASN limits, so it cannot be narrowed down further from the
// MetricsTracer interface.
func relayStatusCategory(status pbv2.Status) string {
	switch status {
	case pbv2.Status_RESERVATION_REFUSED:
		return "constraint"
	case pbv2.Status_RESOURCE_LIMIT_EXCEEDED:
		return "resource_limit"
	case pbv2.Status_PERMISSION_DENIED:
		return "permission_denied"
	case pbv2.Status_NO_RESERVATION:
		return "no_reservation"
	case pbv2.Status_MALFORMED_MESSAGE:
		return "malformed_message"
	case pbv2.Status_CONNECTION_FAILED:
		return "connection_failed"
	case pbv2.Status_UNEXPECTED_MESSAGE:
		return "unexpected_message"
	default:
		return "other"
	}
}

// logRefusal emits a rate-limited, address-free line when the relay rejects a
// reservation request. Suppressed rejections are counted and reported on the
// next emitted line; the atomic counters still record every rejection.
func (metrics *relayMetrics) logRefusal(status pbv2.Status) {
	if metrics.logf == nil {
		return
	}
	now := time.Now()
	if metrics.now != nil {
		now = metrics.now()
	}
	metrics.refusalLogMu.Lock()
	if metrics.refusalLogInterval > 0 && !metrics.lastRefusalLog.IsZero() && now.Sub(metrics.lastRefusalLog) < metrics.refusalLogInterval {
		metrics.suppressedRefusals++
		metrics.refusalLogMu.Unlock()
		return
	}
	suppressed := metrics.suppressedRefusals
	metrics.suppressedRefusals = 0
	metrics.lastRefusalLog = now
	metrics.refusalLogMu.Unlock()
	metrics.logf("LOOM_RELAY_HEALTH event=reservation_refused status=%s category=%s active_reservations=%d max_reservations=%d max_reservations_per_ip=%d max_reservations_per_asn=%d max_reservations_per_peer_effective=%d reservation_ttl=%s suppressed=%d",
		status.String(), relayStatusCategory(status), metrics.activeReservations.Load(),
		metrics.limits.MaxReservations, metrics.limits.MaxReservationsPerIP, metrics.limits.MaxReservationsPerASN,
		metrics.limits.MaxReservationsPerPeerEffective, metrics.limits.ReservationTTL, suppressed)
}

func (metrics *relayMetrics) BytesTransferred(cnt int) { metrics.bytesTransferred.Add(int64(cnt)) }

func (metrics *relayMetrics) snapshot() RelayStatus {
	return RelayStatus{
		Enabled:                            metrics.enabled.Load(),
		Limits:                             metrics.limits,
		ActiveReservations:                 metrics.activeReservations.Load(),
		ReservationsOpenedTotal:            metrics.reservationsOpened.Load(),
		ReservationsRenewedTotal:           metrics.reservationsRenewed.Load(),
		ReservationsClosedTotal:            metrics.reservationsClosed.Load(),
		ReservationRequestsOK:              metrics.reservationRequestsOK.Load(),
		ReservationRequestsRejected:        metrics.reservationRequestsRejected.Load(),
		ReservationRequestsError:           metrics.reservationRequestsError.Load(),
		ReservationRejectionsConstraint:    metrics.reservationRefused.Load(),
		ReservationRejectionsResourceLimit: metrics.reservationResourceLimit.Load(),
		ReservationRejectionsPermission:    metrics.reservationPermissionDenied.Load(),
		ReservationRejectionsOther:         metrics.reservationRejectedOther.Load(),
		ConnectionsOpenedTotal:             metrics.connectionsOpened.Load(),
		ConnectionsClosedTotal:             metrics.connectionsClosed.Load(),
		ConnectionRequestsOK:               metrics.connectionRequestsOK.Load(),
		ConnectionRequestsRejected:         metrics.connectionRequestsRejected.Load(),
		ConnectionRequestsError:            metrics.connectionRequestsError.Load(),
		BytesTransferredTotal:              metrics.bytesTransferred.Load(),
	}
}

// relayLimitsFromResources converts the go-libp2p resource policy into the
// address-free snapshot exposed through RelayStatus and startup JSON.
func relayLimitsFromResources(resources relayv2.Resources) RelayLimits {
	limits := RelayLimits{
		ReservationTTL:                   resources.ReservationTTL,
		MaxReservations:                  resources.MaxReservations,
		MaxReservationsPerIP:             resources.MaxReservationsPerIP,
		MaxReservationsPerASN:            resources.MaxReservationsPerASN,
		MaxReservationsPerPeerConfigured: resources.MaxReservationsPerPeer,
		MaxReservationsPerPeerEffective:  effectiveRelayReservationsPerPeer,
		MaxCircuits:                      resources.MaxCircuits,
		BufferSize:                       resources.BufferSize,
	}
	if resources.Limit != nil {
		limits.LimitBytes = resources.Limit.Data
		limits.LimitDuration = resources.Limit.Duration
	}
	return limits
}
