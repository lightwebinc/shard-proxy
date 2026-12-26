package config

import (
	"net"
	"testing"

	"github.com/lightwebinc/shard-common/shard"
)

// groupAddr renders the control-plane group the way main.go builds it, so
// these tests assert on the address an operator would see on the wire.
func groupAddr(prefix uint16) string {
	return shard.GroupAddr(prefix, shard.DefaultGroupID, shard.GroupBeacon).String()
}

// BRC-126 §Beacon Scopes and BRC-129 §Source Mode and Address Range put the
// 0xFFFD control groups on FF0X::B under SSM: FF05::B:FFFD at site scope,
// FF0E::B:FFFD at global scope, joined as (S,G).
func TestControlGroupPrefixes_SSMUsesFF0XB(t *testing.T) {
	for _, tc := range []struct {
		scope string
		want  uint16
		addr  string
	}{
		{"site", 0xFF05, "ff05::b:fffd"},
		{"global", 0xFF0E, "ff0e::b:fffd"},
	} {
		got, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", tc.scope)
		if err != nil {
			t.Fatalf("scope %s: %v", tc.scope, err)
		}
		if len(got) != 1 || got[0] != tc.want {
			t.Fatalf("scope %s under ssm: prefixes = %#04x, want [%#04x]", tc.scope, got, tc.want)
		}
		if addr := groupAddr(got[0]); !net.ParseIP(addr).Equal(net.ParseIP(tc.addr)) {
			t.Errorf("scope %s under ssm: group = %s, want %s", tc.scope, addr, tc.addr)
		}
	}
}

// Under ASM every compat mode yields the scope-table prefix.
func TestControlGroupPrefixes_ASMUnchanged(t *testing.T) {
	for scope, want := range Scopes {
		for _, compat := range ControlGroupCompatValues {
			got, err := ControlGroupPrefixes(compat, "asm", scope)
			if err != nil {
				t.Fatalf("compat %s scope %s: %v", compat, scope, err)
			}
			if len(got) != 1 || got[0] != want {
				t.Errorf("compat %s scope %s under asm: prefixes = %#04x, want [%#04x]",
					compat, scope, got, want)
			}
		}
	}
}

// "asm-only" never consults -source-mode.
func TestControlGroupPrefixes_ASMOnlyIgnoresSourceMode(t *testing.T) {
	got, err := ControlGroupPrefixes(ControlGroupASMOnly, "ssm", "site")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 0xFF05 {
		t.Fatalf("asm-only under ssm: prefixes = %#04x, want [0xff05]", got)
	}
}

// "both" deduplicates: the scope-table and derived prefixes are the same
// FF0X::B prefix, so it yields one group.
func TestControlGroupPrefixes_BothIsOneGroup(t *testing.T) {
	got, err := ControlGroupPrefixes(ControlGroupBoth, "ssm", "site")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 0xFF05 {
		t.Fatalf("both under ssm: prefixes = %#04x, want [0xff05]", got)
	}
}

// BRC-129 tables an SSM control group at site and global scope only.
// "derived" is an explicit request for the conformant address, so asking
// for one at link or org scope is a config error, not a silent fall back to
// the any-source prefix under a flag named "derived".
func TestControlGroupPrefixes_DerivedRejectsScopesWithNoSSMGroup(t *testing.T) {
	for _, scope := range []string{"link", "org"} {
		if _, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", scope); err == nil {
			t.Errorf("derived scope %s under ssm: want error, got none", scope)
		}
	}
}

// "both" at a scope with no SSM control group yields the scope-table prefix.
func TestControlGroupPrefixes_BothDegradesWhereNoSSMGroupExists(t *testing.T) {
	for scope, want := range map[string]uint16{"link": 0xFF02, "org": 0xFF08} {
		got, err := ControlGroupPrefixes(ControlGroupBoth, "ssm", scope)
		if err != nil {
			t.Fatalf("both scope %s under ssm: %v", scope, err)
		}
		if len(got) != 1 || got[0] != want {
			t.Errorf("both scope %s under ssm: prefixes = %#04x, want [%#04x]", scope, got, want)
		}
	}
}

func TestControlGroupPrefixes_Invalid(t *testing.T) {
	if _, err := ControlGroupPrefixes("sometimes", "ssm", "site"); err == nil {
		t.Error("unknown compat mode: want error, got none")
	}
	if _, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", "nonsense"); err == nil {
		t.Error("unknown scope: want error, got none")
	}
}

// The derived prefix must come from the shared helper the data plane uses,
// not a second table: if shard.Prefix ever changes, this follows it.
func TestControlGroupPrefixes_MatchesSharedHelper(t *testing.T) {
	for scopeName, scope := range map[string]shard.Scope{
		"site":   shard.ScopeSite,
		"global": shard.ScopeGlobal,
	} {
		want, err := shard.Prefix(shard.SourceModeSSM, scope)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", scopeName)
		if err != nil {
			t.Fatal(err)
		}
		if got[0] != want {
			t.Errorf("scope %s: derived %#04x, shard.Prefix says %#04x", scopeName, got[0], want)
		}
	}
}
