package control

import (
	"fmt"

	"github.com/peerpolis/peerpolis/internal/contract"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// GlobalShareGroupPolicyInput captures the facts that govern whether a global shared folder may
// be materialized into one group (Milestone 12).
type GlobalShareGroupPolicyInput struct {
	// Tier is the group's trust tier.
	Tier pbv1.GroupTier
	// Contract is the group's active contract, or nil when none has been received yet.
	Contract *pbv1.GroupContract
	// GroupName is used for UI output only.
	GroupName string
	// LocalMember is false when the local user has no membership row for the group.
	LocalMember bool
	// Override is nil when no per-group override row exists, false when disabled, true when enabled.
	Override *bool
	// ShadowedByExplicitMount is true when the user explicitly mounted the same path in the group.
	ShadowedByExplicitMount bool
	// ProtectedPath is true when the candidate path resolved inside a protected daemon directory.
	ProtectedPath bool
}

// GlobalShareGroupDecision is the resolved per-group intent.
type GlobalShareGroupDecision struct {
	Enabled         bool
	Visibility      pbv1.SwarmVisibility
	ExclusionReason pbv1.GlobalShareExclusionReason
}

func excludedGlobalShare(reason pbv1.GlobalShareExclusionReason) GlobalShareGroupDecision {
	return GlobalShareGroupDecision{
		Enabled:         false,
		Visibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED,
		ExclusionReason: reason,
	}
}

// DecideGlobalShareForGroup resolves eligibility and visibility for one group.
//
// Governance rules (SPEC.md Section 2.3 + Milestone 12):
//   - GROUP_TIER_SELF never receives global shares (reserved for device self-sync).
//   - GROUP_TIER_PUBLIC requires an explicit per-group ENABLE override and is pinned PUBLIC_OPEN.
//   - DYADIC/PRIVATE inherit the contract's resolved default visibility, including
//     HYBRID_RECIPROCAL when allow_public_swarm_bridge is true. There is no per-share cap:
//     the per-group override is the stop mechanism.
//   - The only visibility guard is contract.ResolveSwarmVisibility/ValidateSwarmVisibility,
//     so a bridge-locked group can never resolve to a bridged visibility.
func DecideGlobalShareForGroup(in GlobalShareGroupPolicyInput) (GlobalShareGroupDecision, error) {
	if in.ProtectedPath {
		return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_PROTECTED_PATH), nil
	}

	switch in.Tier {
	case pbv1.GroupTier_GROUP_TIER_SELF:
		return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_TIER_SELF), nil
	case pbv1.GroupTier_GROUP_TIER_DYADIC, pbv1.GroupTier_GROUP_TIER_PRIVATE, pbv1.GroupTier_GROUP_TIER_PUBLIC:
	default:
		return GlobalShareGroupDecision{}, fmt.Errorf("global share policy: %w: %s", contract.ErrInvalidGroupTier, in.Tier.String())
	}

	if !in.LocalMember {
		return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NOT_A_MEMBER), nil
	}
	if in.Override != nil && !*in.Override {
		return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_DISABLED_BY_OVERRIDE), nil
	}
	if in.ShadowedByExplicitMount {
		return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_SHADOWED_BY_EXPLICIT_MOUNT), nil
	}

	if in.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		if in.Override == nil || !*in.Override {
			return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_TIER_PUBLIC_NOT_OPTED_IN), nil
		}
		if err := contract.ValidateSwarmVisibility(in.Tier, in.Contract, pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN); err != nil {
			return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_POLICY_VIOLATION), err
		}
		return GlobalShareGroupDecision{
			Enabled:         true,
			Visibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			ExclusionReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		}, nil
	}

	vis, err := contract.ResolveSwarmVisibility(in.Tier, in.Contract, pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED)
	if err != nil {
		return excludedGlobalShare(pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_POLICY_VIOLATION), err
	}
	return GlobalShareGroupDecision{
		Enabled:         true,
		Visibility:      vis,
		ExclusionReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
	}, nil
}
