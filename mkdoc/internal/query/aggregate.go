package query

// StageKind enumerates aggregation pipeline stages.
type StageKind uint8

const (
	StageMatch StageKind = iota
	StageProject
	StageAddFields
	StageGroup
	StageSort
	StageLimit
	StageSkip
	StageUnwind
	StageLookup
	StageCount
	StageUnionWith
	StageOut
	StageMerge
	StageOther
)

// PipelineStage is one parsed aggregation stage.
//
// Pipeline stages to support (M4):
// $match $project $addFields $set $unset $group $sort $limit $skip $unwind
// $lookup $count $facet $unionWith $out $merge $replaceRoot $replaceWith
// $sortByCount $sample $bucket $bucketAuto $redact
//
// Expression operators: field paths, literals, $cond $switch $ifNull $let,
// arithmetic, comparison, boolean, string, array, date, set, type conversion,
// accumulators ($sum $avg $min $max $first $last $push $addToSet $stdDevPop
// $percentile $median), window functions.
type PipelineStage struct {
	Kind    StageKind
	Name    string
	Args    string
	Path    string
	From    string
	AsField string
}

// Lower folds pipeline stages into one LogicalPlan.
// TODO(M4): implement; $out/$merge write back through the document layer
// (transactional).
func Lower(stages []PipelineStage) (LogicalPlan, error) {
	panic("TODO(M4): pipeline lowering")
}
