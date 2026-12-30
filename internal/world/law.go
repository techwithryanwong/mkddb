package world

import (
	"encoding/json"
	"sync"
)

// LawVersion is the only executable law in this vertical slice.
const LawVersion = "law-v1"

// Transition is one legal typed FSM edge. There are no guardless transitions.
type Transition struct {
	EntityType   string   `json:"entity_type"`
	From         string   `json:"from"`
	Event        string   `json:"event"`
	To           string   `json:"to"`
	AllowedRoles []string `json:"allowed_roles"`
	HumanOnly    bool     `json:"human_only"`
}

// FSMDef describes one small typed FSM.
type FSMDef struct {
	Name        string       `json:"name"`
	States      []string     `json:"states"`
	Initial     string       `json:"initial"`
	Transitions []Transition `json:"transitions"`
}

func tr(entityType, from, event, to string, humanOnly bool, roles ...string) Transition {
	return Transition{EntityType: entityType, From: from, Event: event, To: to, AllowedRoles: roles, HumanOnly: humanOnly}
}

var ideaFSM = FSMDef{
	Name:    "IdeaFSM",
	Initial: "None",
	States:  []string{"None", "Captured", "Clarifying", "Accepted", "Rejected", "Superseded"},
	Transitions: []Transition{
		tr("idea", "None", "CaptureIdea", "Captured", false, "Author"),
		tr("idea", "Captured", "ClarifyIdea", "Clarifying", false, "Author"),
		tr("idea", "Clarifying", "AcceptIdea", "Accepted", false, "Author"),
		tr("idea", "Clarifying", "RejectIdea", "Rejected", false, "Author"),
		tr("idea", "Accepted", "SupersedeIdea", "Superseded", false, "Author"),
	},
}

var changeFSM = FSMDef{
	Name:    "ChangeFSM",
	Initial: "None",
	States:  []string{"None", "Proposed", "SpecLocked", "AcceptanceLocked", "Implementing", "Verifying", "Verified", "Reviewing", "Reviewed", "ReadyForDeployment", "Deploying", "Deployed", "ProductionConfirmed", "Closed", "Reopened", "Reverted", "Abandoned"},
	Transitions: []Transition{
		tr("change", "None", "ProposeChange", "Proposed", false, "Author"),
		tr("change", "Proposed", "LockSpec", "SpecLocked", true, "Approver"),
		tr("change", "SpecLocked", "LockAcceptanceCriteria", "AcceptanceLocked", true, "Approver"),
		tr("change", "AcceptanceLocked", "BeginImplementation", "Implementing", false, "Author"),
		tr("change", "Implementing", "SubmitForVerification", "Verifying", false, "Author"),
		tr("change", "Verifying", "VerificationPassed", "Verified", false, "CI Runner"),
		tr("change", "Verifying", "VerificationFailed", "Implementing", false, "CI Runner"),
		tr("change", "Verified", "RequestReview", "Reviewing", false, "Author"),
		tr("change", "Reviewing", "ApproveReview", "Reviewed", true, "Approver"),
		tr("change", "Reviewing", "RejectReview", "Implementing", true, "Approver"),
		tr("change", "Reviewed", "RequestDeploy", "ReadyForDeployment", true, "Deployer"),
		tr("change", "ReadyForDeployment", "StartDeploy", "Deploying", false, "Deployment Controller"),
		tr("change", "Deploying", "DeploySucceeded", "Deployed", false, "Deployment Controller"),
		tr("change", "Deploying", "DeployFailed", "Reopened", false, "Deployment Controller"),
		tr("change", "Deployed", "ProductionChecksPassed", "ProductionConfirmed", false, "Reconciler", "Deployment Controller"),
		tr("change", "Deployed", "ProductionChecksFailed", "Reverted", false, "Reconciler", "Deployment Controller"),
		tr("change", "ProductionConfirmed", "CloseChange", "Closed", true, "Approver"),
		tr("change", "Deployed", "OpenIncidentOrInvalidate", "Reopened", false, "IncidentCommander"),
		tr("change", "ProductionConfirmed", "OpenIncidentOrInvalidate", "Reopened", false, "IncidentCommander"),
		tr("change", "Closed", "OpenIncidentOrInvalidate", "Reopened", false, "IncidentCommander"),
		tr("change", "Reverted", "ReopenForRepair", "Reopened", false, "Author", "IncidentCommander"),
		tr("change", "Reopened", "ResumeImplementation", "Implementing", false, "Author"),
		tr("change", "Proposed", "Abandon", "Abandoned", false, "Author"),
		tr("change", "SpecLocked", "Abandon", "Abandoned", false, "Author"),
		tr("change", "AcceptanceLocked", "Abandon", "Abandoned", false, "Author"),
		tr("change", "Implementing", "Abandon", "Abandoned", false, "Author"),
	},
}

var transitionIndex = map[string]Transition{}
var guardHashOnce sync.Once
var guardSetHash string

func init() {
	for _, f := range []FSMDef{ideaFSM, changeFSM} {
		for _, t := range f.Transitions {
			transitionIndex[t.EntityType+"|"+t.From+"|"+t.Event] = t
		}
	}
}

// FindTransition looks up a legal transition from the FSM registry.
func FindTransition(entityType, from, event string) (Transition, bool) {
	t, ok := transitionIndex[entityType+"|"+from+"|"+event]
	return t, ok
}

// AllFSMs returns the law definitions.
func AllFSMs() []FSMDef { return []FSMDef{ideaFSM, changeFSM} }

// IsKnownLawVersion reports whether v can legally interpret events.
func IsKnownLawVersion(v string) bool { return v == LawVersion }

// GuardSetHash returns sha256 of the canonical law definitions.
func GuardSetHash() string {
	guardHashOnce.Do(func() {
		b, err := json.Marshal(struct {
			SchemaVersion string   `json:"schema_version"`
			LawVersion    string   `json:"law_version"`
			FSMs          []FSMDef `json:"fsms"`
		}{"world-guard-set-v1", LawVersion, AllFSMs()})
		if err != nil {
			panic(err)
		}
		guardSetHash = HashBytes(b)
	})
	return guardSetHash
}

// IsKnownEntityType reports whether s is a known entity type.
func IsKnownEntityType(s string) bool { return s == "idea" || s == "change" }
