package contract

import (
	"errors"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestValidateSwarmVisibilityMatrix(t *testing.T) {
	t.Parallel()

	lockedContract := &pbv1.GroupContract{
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	bridgeEnabledContract := &pbv1.GroupContract{
		AllowPublicSwarmBridge: true,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}
	publicContract := &pbv1.GroupContract{
		AllowPublicSwarmBridge: true,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
	}

	tests := []struct {
		name      string
		tier      pbv1.GroupTier
		contract  *pbv1.GroupContract
		requested pbv1.SwarmVisibility
		wantErr   error
	}{
		// GROUP_TIER_UNSPECIFIED / SWARM_VISIBILITY_UNSPECIFIED
		{
			name:      "unspecified tier rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_UNSPECIFIED,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   ErrInvalidGroupTier,
		},
		{
			name:      "unspecified visibility rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED,
			wantErr:   ErrInvalidSwarmVisibility,
		},

		// GROUP_TIER_SELF (permanently locked to ISOLATED)
		{
			name:      "self nil contract isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_SELF,
			contract:  nil,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "self locked contract isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_SELF,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "self bridge-enabled contract rejected even for isolated",
			tier:      pbv1.GroupTier_GROUP_TIER_SELF,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   ErrSelfGroupBridgeForbidden,
		},
		{
			name:      "self hybrid rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_SELF,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   ErrSelfGroupBridgeForbidden,
		},
		{
			name:      "self public_open rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_SELF,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			wantErr:   ErrSelfGroupBridgeForbidden,
		},

		// GROUP_TIER_DYADIC
		{
			name:      "dyadic nil contract isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_DYADIC,
			contract:  nil,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "dyadic locked contract hybrid rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_DYADIC,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   ErrPublicSwarmBridgeDisabled,
		},
		{
			name:      "dyadic bridge enabled isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_DYADIC,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "dyadic bridge enabled hybrid allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_DYADIC,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   nil,
		},
		{
			name:      "dyadic public_open rejected even when bridge enabled",
			tier:      pbv1.GroupTier_GROUP_TIER_DYADIC,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			wantErr:   ErrVisibilityPolicyViolation,
		},

		// GROUP_TIER_PRIVATE
		{
			name:      "private nil contract isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  nil,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "private nil contract hybrid rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  nil,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   ErrPublicSwarmBridgeDisabled,
		},
		{
			name:      "private locked contract isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "private locked contract hybrid rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   ErrPublicSwarmBridgeDisabled,
		},
		{
			name:      "private locked contract public_open rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  lockedContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			wantErr:   ErrVisibilityPolicyViolation,
		},
		{
			name:      "private bridge enabled isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "private bridge enabled hybrid allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   nil,
		},
		{
			name:      "private bridge enabled public_open rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
			contract:  bridgeEnabledContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			wantErr:   ErrVisibilityPolicyViolation,
		},

		// GROUP_TIER_PUBLIC
		{
			name:      "public tier public_open allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_PUBLIC,
			contract:  publicContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			wantErr:   nil,
		},
		{
			name:      "public tier isolated allowed",
			tier:      pbv1.GroupTier_GROUP_TIER_PUBLIC,
			contract:  publicContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantErr:   nil,
		},
		{
			name:      "public tier hybrid rejected",
			tier:      pbv1.GroupTier_GROUP_TIER_PUBLIC,
			contract:  publicContract,
			requested: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantErr:   ErrVisibilityPolicyViolation,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateSwarmVisibility(tc.tier, tc.contract, tc.requested)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("ValidateSwarmVisibility returned unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateSwarmVisibility error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateContractVisibilityAndResolve(t *testing.T) {
	t.Parallel()

	// Contract trying to enable public bridge on SELF must fail.
	if err := ValidateContractVisibility(pbv1.GroupTier_GROUP_TIER_SELF, &pbv1.GroupContract{
		AllowPublicSwarmBridge: true,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); !errors.Is(err, ErrSelfGroupBridgeForbidden) {
		t.Fatalf("ValidateContractVisibility(SELF, bridge=true) = %v, want ErrSelfGroupBridgeForbidden", err)
	}

	// Contract with bridge=false cannot set default visibility to HYBRID_RECIPROCAL.
	if err := ValidateContractVisibility(pbv1.GroupTier_GROUP_TIER_PRIVATE, &pbv1.GroupContract{
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}); !errors.Is(err, ErrPublicSwarmBridgeDisabled) {
		t.Fatalf("ValidateContractVisibility(PRIVATE, bridge=false, default=HYBRID) = %v, want ErrPublicSwarmBridgeDisabled", err)
	}

	// ResolveSwarmVisibility uses contract default when UNSPECIFIED.
	vis, err := ResolveSwarmVisibility(
		pbv1.GroupTier_GROUP_TIER_PRIVATE,
		&pbv1.GroupContract{
			AllowPublicSwarmBridge: true,
			DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		},
		pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED,
	)
	if err != nil {
		t.Fatalf("ResolveSwarmVisibility unexpected error: %v", err)
	}
	if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL {
		t.Fatalf("resolved visibility = %s, want HYBRID_RECIPROCAL", vis)
	}
}
