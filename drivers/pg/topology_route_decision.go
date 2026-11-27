package pg

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
)

const (
	// topologyRouteDecisionMaximumEntries bounds cached observations per transaction.
	topologyRouteDecisionMaximumEntries = 64

	// topologyRouteDecisionMaximumBytes bounds aggregate cache-key memory per transaction.
	topologyRouteDecisionMaximumBytes = 64 * 1024

	// topologyRouteDecisionMaximumEntry rejects unusually large individual cache keys.
	topologyRouteDecisionMaximumEntry = 4 * 1024

	// topologyRouteDecisionEntryOverheadBytes estimates the per-entry storage
	// overhead beside the fingerprinted key material itself.
	topologyRouteDecisionEntryOverheadBytes = 64

	// topologyRouteDecisionMaximumRatioPerMille is the frozen v1 edge-to-node
	// ratio bound in per mille, making the accepted estimate exactly
	// edge_count <= node_count.
	topologyRouteDecisionMaximumRatioPerMille = 1000
)

const (
	// topologySynopsisSchemaVersionV2 identifies the synopsis schema version
	// this decision protocol validates against.
	topologySynopsisSchemaVersionV2 = "topology-synopsis-schema-v2"
)

// Route arm vocabulary recorded in TraversalRouteDecision telemetry. The
// Mode field stays a string so the JSON contract is unchanged; these untyped
// constants keep emitted values from drifting between sites.
const (
	// topologyRouteModeIncumbent identifies the incumbent SQL arm.
	topologyRouteModeIncumbent = "incumbent"

	// topologyRouteModeCandidate identifies the snapshot candidate arm.
	topologyRouteModeCandidate = "candidate"
)

// Decline and selection rationale vocabulary recorded in
// TraversalRouteDecision telemetry.
const (
	// topologyRouteReasonDisabled records a decline because the transaction
	// cannot host a snapshot-bound route decision at all.
	topologyRouteReasonDisabled = "topology_route_disabled"

	// topologyRouteReasonParametersUnverifiable records a decline whose
	// parameters could not be fingerprinted deterministically.
	topologyRouteReasonParametersUnverifiable = "topology_route_parameters_unverifiable"

	// topologyRouteReasonSynopsisUnavailable records a decline because the
	// graph's topology synopsis is missing, stale, or empty.
	topologyRouteReasonSynopsisUnavailable = "topology_synopsis_unavailable"

	// topologyRouteReasonEstimateRejected records a decline whose estimator
	// identity or ratio bound failed synopsis validation.
	topologyRouteReasonEstimateRejected = "topology_estimate_rejected"

	// topologyRouteReasonCandidateHit records a repeated exact observation
	// selecting the snapshot candidate arm.
	topologyRouteReasonCandidateHit = "topology_route_candidate_hit"

	// topologyRouteReasonShadowHit records a repeated exact observation the
	// shadow arm declines to incumbent SQL.
	topologyRouteReasonShadowHit = "topology_route_shadow_hit"

	// topologyRouteReasonFirstUseCandidate records the separately versioned
	// first-use protocol selecting the snapshot candidate arm.
	topologyRouteReasonFirstUseCandidate = "topology_route_first_use_candidate"

	// topologyRouteReasonCapacity records a decline because the
	// transaction's observation cache is at capacity.
	topologyRouteReasonCapacity = "topology_route_capacity"

	// topologyRouteReasonShadowMiss records a first observation the shadow
	// arm declines to incumbent SQL.
	topologyRouteReasonShadowMiss = "topology_route_shadow_miss"
)

// topologyRouteDecisionOwner assigns distinct identities to transaction-local route caches.
var topologyRouteDecisionOwner uint64

// TraversalRouteDecision is query-text-free shadow telemetry for a
// transaction-owned topology decision. Shadow decisions never alter emitted
// SQL and never retain caller values.
type TraversalRouteDecision struct {
	// Mode identifies the selected candidate or incumbent arm.
	Mode string `json:"mode"`

	// Reason records the query-text-free rationale for the route decision.
	Reason string `json:"reason"`
}

// TraversalRouteDecisionCollector optionally records aggregate decision
// states. Implementations must not retain the per-transaction cache key.
type TraversalRouteDecisionCollector interface {
	// RecordTraversalRouteDecision receives query-text-free topology routing telemetry.
	RecordTraversalRouteDecision(TraversalRouteDecision)
}

// topologyRouteDecisionCache retains bounded repeated route observations for one transaction.
type topologyRouteDecisionCache struct {
	// owner distinguishes this cache from every other transaction cache.
	owner uint64

	// generation changes after invalidation so prior observations cannot match.
	generation uint64

	// disabled prevents route reuse after a mutation invalidates the synopsis.
	disabled bool

	// entries contains fingerprints of repeated safe observations.
	entries map[string]struct{}

	// bytes tracks the approximate storage used by entries.
	bytes int
}

// newTopologyRouteDecisionCache initializes an empty cache with a unique owner identity.
func newTopologyRouteDecisionCache() *topologyRouteDecisionCache {
	return &topologyRouteDecisionCache{
		owner:   atomic.AddUint64(&topologyRouteDecisionOwner, 1),
		entries: map[string]struct{}{},
	}
}

// topologyRouteParameterFingerprint produces a deterministic digest of JSON-encodable parameters.
func topologyRouteParameterFingerprint(parameters map[string]any) (string, bool) {
	keys := make([]string, 0, len(parameters))
	for key := range parameters {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var canonical strings.Builder
	for _, key := range keys {
		encoded, err := json.Marshal(parameters[key])
		if err != nil {
			return "", false
		}
		fmt.Fprintf(&canonical, "%d:%s:%T:%d:%s|", len(key), key, parameters[key], len(encoded), encoded)
	}
	digest := sha256.Sum256([]byte(canonical.String()))
	return hex.EncodeToString(digest[:]), true
}

// invalidateTopologyRouteDecisions permanently disables the transaction's route cache after mutation.
func (s *transaction) invalidateTopologyRouteDecisions() {
	if s.topologyRouteDecisions == nil {
		return
	}
	s.topologyRouteDecisions.entries = map[string]struct{}{}
	s.topologyRouteDecisions.bytes = 0
	s.topologyRouteDecisions.generation++
	s.topologyRouteDecisions.disabled = true
}

// recordTopologyRouteDecision sends a topology decision to an optional telemetry collector.
func (s *transaction) recordTopologyRouteDecision(decision TraversalRouteDecision) {
	if collector, found := s.schemaManager.translationCacheProvider.(TraversalRouteDecisionCollector); found {
		collector.RecordTraversalRouteDecision(decision)
	}
}

// topologyRouteDecision selects a snapshot-bound fixed-suffix candidate. V4
// selects only on a repeated exact observation; v5 is a separately versioned
// first-use protocol and may select after the same synopsis checks. The
// returned instruction is valid only for the current transaction.
func (s *transaction) topologyRouteDecision(graphID int32, shape TraversalShape, parameters map[string]any, policyIdentity, estimatorVersion string, maximumEdgeToNodeRatioPerMille int64, candidateAuthorized, firstUseAuthorized bool) bool {
	if shape.Version != TraversalFixedSuffixShapeVersion {
		return false
	}
	cache := s.topologyRouteDecisions
	if cache == nil || cache.disabled || s.tx == nil || !stableSnapshotIsolation(s.isolation) {
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeIncumbent,
			Reason: topologyRouteReasonDisabled,
		})
		return false
	}
	parametersFingerprint, valid := topologyRouteParameterFingerprint(parameters)
	if !valid {
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeIncumbent,
			Reason: topologyRouteReasonParametersUnverifiable,
		})
		return false
	}
	synopsis, err := s.traversalTopologySynopsis(graphID)
	if err != nil || !synopsis.Available() || synopsis.SchemaVersion != topologySynopsisSchemaVersionV2 || synopsis.NodeCount == 0 || synopsis.EdgeCount == 0 {
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeIncumbent,
			Reason: topologyRouteReasonSynopsisUnavailable,
		})
		return false
	}
	// v1 freezes a 1000-per-mille limit, so this overflow-safe comparison is
	// exactly edge_count <= node_count. Validation rejects any other threshold
	// until a separately versioned estimator defines its arithmetic.
	if candidateAuthorized && (synopsis.EstimatorVersion != estimatorVersion || maximumEdgeToNodeRatioPerMille != topologyRouteDecisionMaximumRatioPerMille || synopsis.EdgeCount > synopsis.NodeCount) {
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeIncumbent,
			Reason: topologyRouteReasonEstimateRejected,
		})
		return false
	}
	keyMaterial := fmt.Sprintf("%d|%d|%d|%s|%s|%s|%d|%d", cache.owner, graphID, cache.generation, shape.Fingerprint, parametersFingerprint, policyIdentity, synopsis.Epoch, synopsis.CurrentMutationEpoch)
	digest := sha256.Sum256([]byte(keyMaterial))
	key := hex.EncodeToString(digest[:])
	if _, found := cache.entries[key]; found {
		if candidateAuthorized {
			s.recordTopologyRouteDecision(TraversalRouteDecision{
				Mode:   topologyRouteModeCandidate,
				Reason: topologyRouteReasonCandidateHit,
			})
			return true
		}
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeIncumbent,
			Reason: topologyRouteReasonShadowHit,
		})
		return false
	}
	if firstUseAuthorized {
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeCandidate,
			Reason: topologyRouteReasonFirstUseCandidate,
		})
		return true
	}
	entryBytes := len(key) + len(shape.Fingerprint) + len(policyIdentity) + topologyRouteDecisionEntryOverheadBytes
	if entryBytes > topologyRouteDecisionMaximumEntry || len(cache.entries) == topologyRouteDecisionMaximumEntries || cache.bytes+entryBytes > topologyRouteDecisionMaximumBytes {
		s.recordTopologyRouteDecision(TraversalRouteDecision{
			Mode:   topologyRouteModeIncumbent,
			Reason: topologyRouteReasonCapacity,
		})
		return false
	}
	cache.entries[key] = struct{}{}
	cache.bytes += entryBytes
	s.recordTopologyRouteDecision(TraversalRouteDecision{
		Mode:   topologyRouteModeIncumbent,
		Reason: topologyRouteReasonShadowMiss,
	})
	return false
}
