package core

// Hard limits from docs/OPERATIONS.md §2 consolidated for enforcement points
// (task M2-18, audit G14). Values are byte counts unless noted.
const (
	MaxDocumentBytes       = 16 * 1024 * 1024 // maxBsonObjectSize / DocMaxBytes default
	MaxBSONNestingDepth    = 100
	MaxFieldNameBytes      = 1024
	MaxIndexKeyBytes       = 1024 // per index key (compound keys are concatenated)
	MaxAggregationStages   = 1000
	MaxFacetSubPipelines   = 16
	MaxWriteBatchSize      = 100000
	MaxMessageSizeBytes    = 48 * 1024 * 1024
	MaxFilterDepth         = 20
	MaxCollectionNameBytes = 120
	MaxDatabaseNameBytes   = 63
)

// TODO(M2-18): add validators used by codec/filter/aggregation/index-manager
// and protocol, plus conformance tests proving each limit is enforced with a
// deterministic core.Error (KindValidation / KindOverloaded as appropriate).
