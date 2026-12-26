package config

import (
	"fmt"
	"strings"

	"github.com/lightwebinc/shard-common/shard"
)

// Control-plane group derivation (BRC-126 §Beacon Scopes, BRC-129
// §Source Mode and Address Range).
//
// The control-plane groups sit in the FF0X::B block at index 0xFFFD, which
// the BRC-126 ADVERT beacon and the BRC-139 shard manifest share:
// FF05::B:FFFD at site scope, FF0E::B:FFFD at global scope. Under
// -source-mode=ssm the group address is the same and receivers join it as
// (S,G) with the configured sources. [shard.Prefix] returns the same prefix
// as the any-source scope table at site and global scope.
//
// -control-group-compat therefore resolves to one group in every mode:
// "asm-only", "both" and "derived" all yield the same single prefix. The
// flag is kept so existing configs still parse. Under "derived" with
// -source-mode=ssm, a scope with no SSM control group (link, org) is a
// config error.
const (
	// ControlGroupASMOnly always derives the any-source FF0X prefix from
	// the scope table, ignoring -source-mode.
	ControlGroupASMOnly = "asm-only"

	// ControlGroupBoth derives both prefixes (the scope-table prefix and the
	// derived one) and deduplicates them; at site and global scope they
	// are the same FF0X::B group.
	ControlGroupBoth = "both"

	// ControlGroupDerived derives the prefix from (-source-mode, scope)
	// per BRC-126/BRC-129.
	ControlGroupDerived = "derived"
)

// ControlGroupCompatValues lists the accepted -control-group-compat values
// for flag help and validation.
var ControlGroupCompatValues = []string{ControlGroupASMOnly, ControlGroupBoth, ControlGroupDerived}

// ControlGroupPrefixes returns the upper-16-bit multicast prefixes the
// control-plane groups (index 0xFFFD) are derived from, in the order they
// should be joined or sent to: the scope-table prefix first, the derived
// prefix second, deduplicated when they coincide (at site and global scope
// they always do).
//
// The SSM prefix comes from [shard.Prefix], the same helper the data plane
// uses to build Config.MCPrefix; the scope table below is only consulted
// for the any-source form, which it already held.
//
// BRC-129 defines SSM control groups at site and global scope only (FF05::B
// and FF0E::B); "link" and "org" have no SSM control group. Under "derived"
// asking for one at such a scope is a config error. Under
// "both" it yields the scope-table prefix. Under ASM all four scope names
// yield the scope-table prefix.
func ControlGroupPrefixes(compat, sourceMode, scopeName string) ([]uint16, error) {
	asm, ok := Scopes[scopeName]
	if !ok {
		return nil, fmt.Errorf("unknown scope %q; valid values: link, site, org, global", scopeName)
	}

	switch compat {
	case ControlGroupASMOnly:
		// Never consults -source-mode.
		return []uint16{asm}, nil
	case ControlGroupBoth, ControlGroupDerived:
	default:
		return nil, fmt.Errorf("invalid -control-group-compat %q (%s)",
			compat, strings.Join(ControlGroupCompatValues, "|"))
	}

	derived := asm
	if strings.EqualFold(sourceMode, "ssm") {
		sc, err := shard.ParseScope(scopeName)
		switch {
		case err != nil && compat == ControlGroupDerived:
			// BRC-129 has no SSM control group at this scope.
			return nil, fmt.Errorf("-control-group-compat=derived with -source-mode=ssm needs a scope BRC-129 "+
				"defines an SSM control group for (site|global), got %q", scopeName)
		case err != nil:
			// "both": only the scope-table form exists at this scope; the
			// resolved group list is logged at startup.
		default:
			p, perr := shard.Prefix(shard.SourceModeSSM, sc)
			if perr != nil {
				return nil, perr
			}
			derived = p
		}
	}

	if compat == ControlGroupDerived || derived == asm {
		return []uint16{derived}, nil
	}
	return []uint16{asm, derived}, nil
}

// ManifestBeaconGroupPrefixes resolves the prefixes for this proxy's manifest
// beacon join (BRC-129 index 0xFFFD) from -control-group-compat, -source-mode
// and -manifest-beacon-scope.
//
// The proxy is a RECEIVER on this group; its default is "both", which
// resolves to the single FF0X::B:FFFD group at site and global scope.
func (c *Config) ManifestBeaconGroupPrefixes() ([]uint16, error) {
	return ControlGroupPrefixes(c.ControlGroupCompat, c.SourceMode, c.AutoConfigBeaconScope)
}
