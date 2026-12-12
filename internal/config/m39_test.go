package config

import "testing"

func TestM39IPPreferenceNormalizeAndValidate(t *testing.T) {
	var n NetworkConfig
	n.IPPreference = " IPv6 "
	n.Normalize()
	if n.IPPreference != IPPreferenceIPv6 {
		t.Fatalf("normalize = %q", n.IPPreference)
	}
	if err := n.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	n.IPPreference = "carrier-pigeon"
	if err := n.Validate(); err == nil {
		t.Fatal("invalid preference must fail validation")
	}
}
