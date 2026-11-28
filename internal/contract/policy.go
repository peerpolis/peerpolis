package contract

import (
	"errors"
	"fmt"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

var (
	// ErrInvalidGroupTier indicates an unspecified or unknown GroupTier.
	ErrInvalidGroupTier = errors.New("contract policy: invalid group tier")
	// ErrInvalidSwarmVisibility indicates an unspecified or unknown SwarmVisibility.
	ErrInvalidSwarmVisibility = errors.New("contract policy: invalid swarm visibility")
	// ErrSelfGroupBridgeForbidden indicates an attempt to enable public swarm bridging on Tier 0 (SELF).
	ErrSelfGroupBridgeForbidden = errors.New("contract policy: GROUP_TIER_SELF is permanently locked to SWARM_VISIBILITY_ISOLATED")
	// ErrPublicSwarmBridgeDisabled indicates a request for HYBRID_RECIPROCAL when allow_public_swarm_bridge is false.
	ErrPublicSwarmBridgeDisabled = errors.New("contract policy: public swarm bridge is disabled by group contract")
	// ErrVisibilityPolicyViolation indicates a SwarmVisibility value incompatible with the group's tier.
	ErrVisibilityPolicyViolation = errors.New("contract policy: swarm visibility not permitted for group tier")
)

// DefaultSwarmVisibilityForTier returns the canonical default SwarmVisibility for tier
// when no active GroupContract specifies an override.
func DefaultSwarmVisibilityForTier(tier pbv1.GroupTier) (pbv1.SwarmVisibility, error) {
	switch tier {
	case pbv1.GroupTier_GROUP_TIER_SELF,
		pbv1.GroupTier_GROUP_TIER_DYADIC,
		pbv1.GroupTier_GROUP_TIER_PRIVATE:
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, nil
	case pbv1.GroupTier_GROUP_TIER_PUBLIC:
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, nil
	default:
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, fmt.Errorf("%w: %s", ErrInvalidGroupTier, tier.String())
	}
}

// ValidateContractVisibility checks that a GroupContract's visibility governance settings
// (allow_public_swarm_bridge and default_swarm_visibility) obey tier invariants.
func ValidateContractVisibility(tier pbv1.GroupTier, contract *pbv1.GroupContract) error {
	if contract == nil {
		_, err := DefaultSwarmVisibilityForTier(tier)
		return err
	}

	switch tier {
	case pbv1.GroupTier_GROUP_TIER_SELF:
		if contract.AllowPublicSwarmBridge {
			return fmt.Errorf("%w: allow_public_swarm_bridge must be false", ErrSelfGroupBridgeForbidden)
		}
		def := contract.DefaultSwarmVisibility
		if def == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			def = pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED
		}
		return ValidateSwarmVisibility(tier, contract, def)

	case pbv1.GroupTier_GROUP_TIER_DYADIC, pbv1.GroupTier_GROUP_TIER_PRIVATE:
		def := contract.DefaultSwarmVisibility
		if def == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			def = pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED
		}
		return ValidateSwarmVisibility(tier, contract, def)

	case pbv1.GroupTier_GROUP_TIER_PUBLIC:
		def := contract.DefaultSwarmVisibility
		if def == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			def = pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN
		}
		return ValidateSwarmVisibility(tier, contract, def)

	default:
		return fmt.Errorf("%w: %s", ErrInvalidGroupTier, tier.String())
	}
}

// ValidateSwarmVisibility enforces SPEC.md Section 2.3 governance rules across all group tiers
// and the GroupContract.allow_public_swarm_bridge contract lock.
func ValidateSwarmVisibility(tier pbv1.GroupTier, contract *pbv1.GroupContract, requested pbv1.SwarmVisibility) error {
	switch tier {
	case pbv1.GroupTier_GROUP_TIER_SELF,
		pbv1.GroupTier_GROUP_TIER_DYADIC,
		pbv1.GroupTier_GROUP_TIER_PRIVATE,
		pbv1.GroupTier_GROUP_TIER_PUBLIC:
	default:
		return fmt.Errorf("%w: %s", ErrInvalidGroupTier, tier.String())
	}

	switch requested {
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN:
	default:
		return fmt.Errorf("%w: %s", ErrInvalidSwarmVisibility, requested.String())
	}

	switch tier {
	case pbv1.GroupTier_GROUP_TIER_SELF:
		if contract != nil && contract.AllowPublicSwarmBridge {
			return fmt.Errorf("%w: contract has allow_public_swarm_bridge=true", ErrSelfGroupBridgeForbidden)
		}
		if requested != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
			return fmt.Errorf("%w: requested %s for GROUP_TIER_SELF", ErrSelfGroupBridgeForbidden, requested.String())
		}
		return nil

	case pbv1.GroupTier_GROUP_TIER_DYADIC, pbv1.GroupTier_GROUP_TIER_PRIVATE:
		switch requested {
		case pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
			return nil
		case pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL:
			if contract == nil || !contract.AllowPublicSwarmBridge {
				return fmt.Errorf("%w: requested %s in %s group", ErrPublicSwarmBridgeDisabled, requested.String(), tier.String())
			}
			return nil
		case pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN:
			return fmt.Errorf("%w: %s is only allowed for GROUP_TIER_PUBLIC (got %s)", ErrVisibilityPolicyViolation, requested.String(), tier.String())
		}

	case pbv1.GroupTier_GROUP_TIER_PUBLIC:
		switch requested {
		case pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
			return nil
		case pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL:
			return fmt.Errorf("%w: %s is only allowed for DYADIC/PRIVATE groups (use PUBLIC_OPEN or ISOLATED for GROUP_TIER_PUBLIC)", ErrVisibilityPolicyViolation, requested.String())
		}
	}

	return fmt.Errorf("%w: tier=%s visibility=%s", ErrVisibilityPolicyViolation, tier.String(), requested.String())
}

// ResolveSwarmVisibility resolves SWARM_VISIBILITY_UNSPECIFIED to the contract's
// default_swarm_visibility (or tier default) and validates the resulting visibility.
func ResolveSwarmVisibility(tier pbv1.GroupTier, contract *pbv1.GroupContract, requested pbv1.SwarmVisibility) (pbv1.SwarmVisibility, error) {
	resolved := requested
	if resolved == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		if contract != nil && contract.DefaultSwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			resolved = contract.DefaultSwarmVisibility
		} else {
			def, err := DefaultSwarmVisibilityForTier(tier)
			if err != nil {
				return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, err
			}
			resolved = def
		}
	}
	if err := ValidateSwarmVisibility(tier, contract, resolved); err != nil {
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, err
	}
	return resolved, nil
}
