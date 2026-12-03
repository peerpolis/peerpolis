package control

import (
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func boolPtr(v bool) *bool { return &v }

func TestDecideGlobalShareForGroup(t *testing.T) {
	privateIsolated := &pbv1.GroupContract{DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED}
	privateHybrid := &pbv1.GroupContract{
		AllowPublicSwarmBridge: true,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}
	lockedWithHybridDefault := &pbv1.GroupContract{
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}
	publicOpen := &pbv1.GroupContract{
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
	}

	cases := []struct {
		name       string
		in         GlobalShareGroupPolicyInput
		wantEnable bool
		wantVis    pbv1.SwarmVisibility
		wantReason pbv1.GlobalShareExclusionReason
		wantErr    bool
	}{
		{
			name:       "self is never eligible",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_SELF, LocalMember: true, Override: boolPtr(true)},
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_TIER_SELF,
		},
		{
			name:       "private without contract defaults to isolated",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, LocalMember: true},
			wantEnable: true,
			wantVis:    pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		},
		{
			name:       "dyadic locked contract stays isolated",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_DYADIC, Contract: privateIsolated, LocalMember: true},
			wantEnable: true,
			wantVis:    pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		},
		{
			name:       "bridge-enabled group auto-escalates to hybrid",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, Contract: privateHybrid, LocalMember: true},
			wantEnable: true,
			wantVis:    pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		},
		{
			name:    "locked contract with hybrid default is rejected",
			in:      GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, Contract: lockedWithHybridDefault, LocalMember: true},
			wantErr: true,
		},
		{
			name:       "public requires explicit opt-in",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PUBLIC, Contract: publicOpen, LocalMember: true},
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_TIER_PUBLIC_NOT_OPTED_IN,
		},
		{
			name:       "public with explicit enable is public open",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PUBLIC, Contract: publicOpen, LocalMember: true, Override: boolPtr(true)},
			wantEnable: true,
			wantVis:    pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		},
		{
			name:       "disabled by override",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, Contract: privateIsolated, LocalMember: true, Override: boolPtr(false)},
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_DISABLED_BY_OVERRIDE,
		},
		{
			name:       "shadowed by explicit mount",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, Contract: privateIsolated, LocalMember: true, ShadowedByExplicitMount: true},
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_SHADOWED_BY_EXPLICIT_MOUNT,
		},
		{
			name:       "non-member is excluded",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, Contract: privateIsolated},
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NOT_A_MEMBER,
		},
		{
			name:       "protected path is excluded",
			in:         GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, Contract: privateIsolated, LocalMember: true, ProtectedPath: true},
			wantReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_PROTECTED_PATH,
		},
		{
			name:    "unspecified tier is rejected",
			in:      GlobalShareGroupPolicyInput{Tier: pbv1.GroupTier_GROUP_TIER_UNSPECIFIED, LocalMember: true},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecideGlobalShareForGroup(tc.in)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got decision %+v", got)
				}
				if got.Enabled {
					t.Fatalf("errored decision must not be enabled: %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Enabled != tc.wantEnable {
				t.Fatalf("Enabled = %v, want %v", got.Enabled, tc.wantEnable)
			}
			if got.ExclusionReason != tc.wantReason {
				t.Fatalf("ExclusionReason = %v, want %v", got.ExclusionReason, tc.wantReason)
			}
			if got.Enabled && got.Visibility != tc.wantVis {
				t.Fatalf("Visibility = %v, want %v", got.Visibility, tc.wantVis)
			}
			if !got.Enabled && got.Visibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
				t.Fatalf("excluded decision must not carry a visibility: %v", got.Visibility)
			}
		})
	}
}
