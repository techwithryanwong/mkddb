package query

// Statement is a parsed SQL statement.
type Statement struct {
	Raw              string       `json:"-"`
	Kind             string       `json:"kind"`
	PlaceholderCount int          `json:"placeholder_count,omitempty"`
	Hints            []string     `json:"hints,omitempty"`
	TruncateRowTable string       `json:"truncate_row_table,omitempty"`
	Create           *CreateTable `json:"create,omitempty"`
	Drop             *DropTable   `json:"drop,omitempty"`
	Insert           *Insert      `json:"insert,omitempty"`
	Select           *Select      `json:"select,omitempty"`
	Update           *Update      `json:"update,omitempty"`
	Delete           *Delete      `json:"delete,omitempty"`
	Explain          *Explain     `json:"explain,omitempty"`
}

// TypeSpec is a parsed MySQL data type. Args holds numeric parameters
// (length/precision/scale) and StrArgs holds string parameters for ENUM/SET.
type TypeSpec struct {
	Name    string
	Args    []int
	StrArgs []string
	HasArgs bool
}

type ReferenceDef struct {
	Table    string
	Columns  []string
	Match    string
	OnDelete string
	OnUpdate string
}

type ColumnDef struct {
	Name          string
	Type          TypeSpec
	Nullable      bool
	Primary       bool
	Unique        bool
	AutoIncrement bool

	Unsigned      bool
	Zerofill      bool
	Signed        bool
	BinaryAttr    bool
	Charset       string
	Collate       string
	Comment       string
	ColumnFormat  string
	Storage       string
	Visibility    string // "", "VISIBLE", "INVISIBLE"
	SRID          *int64
	DefaultExpr   Expr
	HasDefault    bool
	OnUpdateExpr  Expr
	GeneratedExpr Expr
	GeneratedKind string // "", "VIRTUAL", "STORED"
	HasGenerated  bool
	SerialDefault bool
	References    *ReferenceDef
	CheckExprs    []Expr
	Unsupported   string
}

type CreateTable struct {
	Name           string
	IfNotExists    bool
	Columns        []ColumnDef
	PrimaryKey     string // optional table-level single-column PK
	PrimaryDecl    bool
	PrimaryColumns []string
	UniqueCols     []string
	UniqueGroups   [][]string
	Indexes        []IndexDef
	Checks         []CheckDef
	ForeignKeys    []ForeignKeyDef

	Temporary      bool
	OrReplace      bool
	LikeTable      string
	AsQuery        *Select
	HasSelect      bool
	HasOptions     bool
	HasPartition   bool
	PartitionSQL   string
	Charset        string
	Collation      string
	Engine         string
	RowFormat      string
	Tablespace     string
	Compression    string
	Encryption     string
	Comment        string
	AutoIncrement  string
	BackfillRow    string
	DataDirectory  string
	IndexDirectory string
	Unsupported    string
}

type IndexDef struct {
	Name        string
	Columns     []string
	Expressions []string
	PrefixLen   []int
	Unique      bool
	Fulltext    bool
	Spatial     bool
}

type CheckDef struct {
	Name string
	Expr Expr
}

type ForeignKeyDef struct {
	Name       string
	Columns    []string
	RefTable   string
	RefColumns []string
	OnDelete   string
	OnUpdate   string
}

type DropTable struct {
	Name        string
	IfExists    bool
	Names       []string
	Temporary   bool
	Restrict    bool
	Cascade     bool
	Unsupported string
}

type Insert struct {
	Table   string
	Columns []string
	Rows    [][]Expr

	Replace        bool
	Ignore         bool
	Qualified      []string
	Partition      []string
	HasColumnList  bool
	RowStyle       string // "", "PAREN", "ROW"
	SetAssignments []Assignment
	SelectQuery    *Select
	OnDuplicate    []Assignment
	Alias          string
	AliasColumns   []string
	HasAlias       bool
	Unsupported    string
}

type Select struct {
	// Legacy fields used by mkddb's v0 planner/executor.
	Table     string
	Star      bool
	CountStar bool
	Columns   []string
	Where     Expr
	OrderBy   []OrderItem
	Limit     *int64
	Offset    *int64

	// Extended parsed query structure.
	With        *WithClause
	Modifiers   []string
	Items       []SelectItem
	From        TableExpr
	NoFrom      bool
	Values      [][]Expr
	GroupBy     []OrderItem
	WithRollup  bool
	Having      Expr
	Window      []WindowDef
	Into        *IntoClause
	Lock        string
	Unions      []UnionPart
	LimitExpr   Expr
	OffsetExpr  Expr
	Unsupported string
	Hints       []string `json:"hints,omitempty"`

	// FromPreordered marks a shallow planner copy whose From join tree has
	// already been reordered by the cost-based join optimizer.
	FromPreordered bool `json:"-"`
	// PreferPKOrderLimit is set by bounded UPDATE/DELETE streaming scans so the
	// planner chooses a forward rowid-PK-order scan with early LIMIT stop
	// instead of an unbounded secondary-index scan plus sort.
	PreferPKOrderLimit bool `json:"-"`
}

type SelectItem struct {
	Expr       Expr
	Star       bool
	Qualifiers []string
	Alias      string
	HasAlias   bool
}

type OrderItem struct {
	Column string
	Expr   Expr
	Desc   bool
}

type Assignment struct {
	Column     string
	Qualifiers []string
	Expr       Expr
}

type Update struct {
	Table       string
	Assignments []Assignment
	Where       Expr

	From         TableExpr
	HasJoins     bool
	MultiTable   bool
	OrderBy      []OrderItem
	Limit        Expr
	HasPartition bool
	Unsupported  string
}

type Delete struct {
	Table string
	Where Expr

	Targets      []string
	FromTables   TableExpr
	UsingTarget  TableExpr
	HasJoins     bool
	MultiTable   bool
	Using        bool
	Alias        string
	OrderBy      []OrderItem
	Limit        Expr
	HasPartition bool
	Unsupported  string
}

type Explain struct {
	Select      *Select
	Format      string // "", "traditional", "json", "tree"
	Unsupported string
}

// ---- Query-expression helper structures ----

type WithClause struct {
	Recursive bool
	CTEs      []CTE
}

type CTE struct {
	Name    string
	Columns []string
	Query   *Select
}

type UnionPart struct {
	Op     string // UNION, INTERSECT, EXCEPT
	All    bool
	Select *Select
}

type WindowDef struct {
	Name string
	Spec *WindowSpec
}

type WindowSpec struct {
	Ref         string
	PartitionBy []Expr
	OrderBy     []OrderItem
	Frame       []string
	Unit        string // ROWS or RANGE
}

type IntoClause struct {
	Kind    string // OUTFILE, DUMPFILE, VARS
	File    string
	Vars    []string
	Options []string
}

// ---- Table references ----

type TableExpr interface{ tableExprNode() }

type TableName struct {
	Qualifiers    []string
	Name          string
	Alias         string
	HasAlias      bool
	ColumnAliases []string
	Partitions    []string
	IndexHints    bool
	VindexHints   bool
	Hints         []IndexHint
}

type IndexHint struct {
	Action  string
	Scope   string
	Indexes []string
}

func (*TableName) tableExprNode() {}

type DerivedTable struct {
	Query         *Select
	Alias         string
	HasAlias      bool
	ColumnAliases []string
	Lateral       bool
}

func (*DerivedTable) tableExprNode() {}

type TableFunction struct {
	Name          string
	Qualifiers    []string
	Args          []Expr
	RawBody       string
	Alias         string
	HasAlias      bool
	ColumnAliases []string
}

func (*TableFunction) tableExprNode() {}

type JoinedTable struct {
	Left       TableExpr
	Right      TableExpr
	JoinType   string // COMMA, JOIN, INNER JOIN, CROSS JOIN, LEFT JOIN, RIGHT JOIN, STRAIGHT_JOIN, NATURAL ...
	Natural    bool
	On         Expr
	Using      []string
	PlanMethod string // optimizer-chosen physical join method for this step
}

func (*JoinedTable) tableExprNode() {}

// ---- Expressions ----

// Expr is a scalar SQL expression.
type Expr interface{ exprNode() }

type Literal struct {
	Value any // nil, int64, float64, string, bool
	Raw   string
}
type Placeholder struct{ Index int }
type ColumnRef struct {
	Qualifiers []string
	Name       string
}
type StarExpr struct{ Qualifiers []string }
type VariableExpr struct {
	Kind string // user, system, bind
	Name string
}
type DefaultExpr struct{ Column string }
type BinaryExpr struct {
	Op          string
	Left, Right Expr
}
type UnaryExpr struct {
	Op string // NOT,!,~,-,+,BINARY
	X  Expr
}
type BetweenExpr struct {
	X, Low, High Expr
	Not          bool
}
type InExpr struct {
	X     Expr
	List  []Expr
	Query *Select
	Not   bool
}
type IsNullExpr struct {
	X    Expr
	What string // NULL (default), TRUE, FALSE, UNKNOWN
	Not  bool
}
type LikeExpr struct {
	X, Pattern, Escape Expr
	Op                 string // LIKE, REGEXP, RLIKE
	Not                bool
}
type MemberOfExpr struct {
	X, Set Expr
	Not    bool
}
type CaseExpr struct {
	Operand Expr
	Whens   []CaseWhen
	Else    Expr
}
type CaseWhen struct {
	Cond  Expr
	Value Expr
}
type FuncCall struct {
	Qualifiers    []string
	Name          string
	Args          []Expr
	Distinct      bool
	Star          bool
	OrderBy       []OrderItem
	Separator     string
	Limit         Expr
	Over          *WindowSpec
	NullTreatment string // IGNORE NULLS / RESPECT NULLS
	FromPosition  string // FROM FIRST / FROM LAST
	UsingCharset  string
	WeightAs      string // WEIGHT_STRING(... AS CHAR(n)|BINARY(n))
	WeightLen     int
}
type CastExpr struct {
	X       Expr
	Type    *TypeSpec
	Charset string
	Convert bool
}
type IntervalExpr struct {
	Value Expr
	Unit  string
}
type CollateExpr struct {
	X         Expr
	Collation string
}
type ExistsExpr struct {
	Query *Select
}
type SubqueryExpr struct {
	Query *Select
}
type TupleExpr struct {
	Values []Expr
}
type MatchExpr struct {
	Columns  []Expr
	Against  Expr
	Modifier string
}
type RowExpr struct {
	Values []Expr
}
type ExtractExpr struct {
	Unit string
	X    Expr
}
type TrimExpr struct {
	Mode   string
	Rem    Expr
	X      Expr
	HasRem bool
}
type PositionExpr struct {
	Substr Expr
	Str    Expr
}

func (*Literal) exprNode()      {}
func (*Placeholder) exprNode()  {}
func (*ColumnRef) exprNode()    {}
func (*StarExpr) exprNode()     {}
func (*VariableExpr) exprNode() {}
func (*DefaultExpr) exprNode()  {}
func (*BinaryExpr) exprNode()   {}
func (*UnaryExpr) exprNode()    {}
func (*BetweenExpr) exprNode()  {}
func (*InExpr) exprNode()       {}
func (*IsNullExpr) exprNode()   {}
func (*LikeExpr) exprNode()     {}
func (*MemberOfExpr) exprNode() {}
func (*CaseExpr) exprNode()     {}
func (*FuncCall) exprNode()     {}
func (*CastExpr) exprNode()     {}
func (*IntervalExpr) exprNode() {}
func (*CollateExpr) exprNode()  {}
func (*ExistsExpr) exprNode()   {}
func (*SubqueryExpr) exprNode() {}
func (*TupleExpr) exprNode()    {}
func (*MatchExpr) exprNode()    {}
func (*RowExpr) exprNode()      {}
func (*ExtractExpr) exprNode()  {}
func (*TrimExpr) exprNode()     {}
func (*PositionExpr) exprNode() {}
