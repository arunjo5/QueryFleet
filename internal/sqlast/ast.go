// Package sqlast holds the QueryFleet subset of SQL. Keeping the parser's
// generated types behind this boundary lets plans and operators stay in Go.
package sqlast

// Select lists the input tables in SQL order. Each explicit join keeps its
// own ON scope until the planner resolves potentially ambiguous names.
type Select struct {
	Targets []Target
	From    []Table
	Joins   []JoinCondition
	Where   *Expr
	GroupBy []*Expr
	OrderBy []Order
	Limit   *int64
}

type JoinCondition struct {
	Tables []Table
	On     *Expr
}

type Table struct {
	Name, Alias string
}

func (t Table) Binding() string {
	if t.Alias != "" {
		return t.Alias
	}
	return t.Name
}

type Target struct {
	Expr  *Expr
	Alias string
}

type Order struct {
	Expr *Expr
	Desc bool
}

// Expr is a column, literal, scalar operation or aggregate. Op uses lowercase
// SQL spelling. Text holds a column name, literal text or aggregate name.
// A searched case has condition/value pairs followed by an explicit ELSE
// (a null literal when omitted). A count(*) has no arguments.
type Expr struct {
	Op    string
	Table string
	Text  string
	Args  []*Expr
}

func (e *Expr) Walk(visit func(*Expr)) {
	if e == nil {
		return
	}
	visit(e)
	for _, arg := range e.Args {
		arg.Walk(visit)
	}
}
