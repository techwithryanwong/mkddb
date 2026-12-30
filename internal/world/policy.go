package world

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// RolePolicy maps actors to roles and LLM-forbidden roles.
type RolePolicy struct {
	Actors            map[string][]string `json:"actors"`
	LLMForbiddenRoles []string            `json:"llm_forbidden_roles"`
}

// RiskTierPolicy is the guard/evidence policy for a risk tier.
type RiskTierPolicy struct {
	Description           string   `json:"description"`
	MaxEvidenceAgeSeconds int64    `json:"max_evidence_age_seconds"`
	RequiredValidators    []string `json:"required_validators"`
}

// Policies holds loaded local policy files and pinned hashes.
type Policies struct {
	Roles               RolePolicy
	RiskTiers           map[string]RiskTierPolicy
	ValidatorBundleHash string
	Root                string
}

// LoadPolicies loads roles.json, risk_tiers.json and hashes ci/validator_bundle.json.
func LoadPolicies(root string) (*Policies, error) {
	p := &Policies{Root: root, RiskTiers: map[string]RiskTierPolicy{}}
	rolesBytes, err := os.ReadFile(filepath.Join(root, "policies", "roles.json"))
	if err != nil {
		return nil, fmt.Errorf("read roles policy: %w", err)
	}
	if err := json.Unmarshal(rolesBytes, &p.Roles); err != nil {
		return nil, fmt.Errorf("parse roles policy: %w", err)
	}
	tiersBytes, err := os.ReadFile(filepath.Join(root, "policies", "risk_tiers.json"))
	if err != nil {
		return nil, fmt.Errorf("read risk tiers: %w", err)
	}
	if err := json.Unmarshal(tiersBytes, &p.RiskTiers); err != nil {
		return nil, fmt.Errorf("parse risk tiers: %w", err)
	}
	bundleBytes, err := os.ReadFile(filepath.Join(root, "ci", "validator_bundle.json"))
	if err != nil {
		return nil, fmt.Errorf("read validator bundle: %w", err)
	}
	p.ValidatorBundleHash = HashBytes(bundleBytes)
	return p, nil
}

// ActorRoles returns the roles held by an actor.
func (p *Policies) ActorRoles(actorID string) []string {
	return p.Roles.Actors[actorID]
}

// HasRole reports whether actorID holds role.
func (p *Policies) HasRole(actorID, role string) bool {
	for _, r := range p.ActorRoles(actorID) {
		if r == role {
			return true
		}
	}
	return false
}

// HasAnyRole reports whether actorID holds any of roles.
func (p *Policies) HasAnyRole(actorID string, roles []string) bool {
	for _, r := range roles {
		if p.HasRole(actorID, r) {
			return true
		}
	}
	return false
}

// IsLLMForbiddenRole reports whether role may never be held by an LLM actor.
func (p *Policies) IsLLMForbiddenRole(role string) bool {
	for _, r := range p.Roles.LLMForbiddenRoles {
		if r == role {
			return true
		}
	}
	return false
}

// IsRegisteredActor reports whether actor ID appears in roles.json.
func (p *Policies) IsRegisteredActor(actorID string) bool {
	_, ok := p.Roles.Actors[actorID]
	return ok
}

// ActorTypeFor returns the actor type prefix before the first colon.
func ActorTypeFor(actorID string) string {
	i := strings.Index(actorID, ":")
	if i <= 0 {
		return ""
	}
	return actorID[:i]
}
