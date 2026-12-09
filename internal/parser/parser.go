// Package parser translates PostgreSQL syntax into the SQL subset QueryFleet
// can plan. No PostgreSQL nodes escape this package.
package parser

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"

	"queryfleet/internal/sqlast"
)

// Parse accepts one read-only SELECT. Reject any clause we cannot represent:
// dropping a valid PostgreSQL clause could silently change the result.
func Parse(sql string) (*sqlast.Select, error) {
	// libpg_query receives a C string and would ignore everything after NUL.
	if strings.IndexByte(sql, 0) >= 0 {
		return nil, errors.New("SQL contains a NUL byte")
	}
	tree, err := pg.Parse(sql)
	if err != nil {
		return nil, fmt.Errorf("parse SQL: %w", err)
	}
	if len(tree.Stmts) != 1 || tree.Stmts[0].Stmt.GetSelectStmt() == nil {
		return nil, errors.New("expected one SELECT statement")
	}
	s := tree.Stmts[0].Stmt.GetSelectStmt()
	switch {
	case s.Op != pg.SetOperation_SETOP_NONE || s.WithClause != nil || len(s.ValuesLists) != 0:
		return nil, errors.New("set operations, WITH and VALUES are unsupported")
	case s.IntoClause != nil || len(s.LockingClause) != 0:
		return nil, errors.New("SELECT INTO and row locking are unsupported")
	case len(s.DistinctClause) != 0 || s.GroupDistinct || s.HavingClause != nil || len(s.WindowClause) != 0:
		return nil, errors.New("DISTINCT, HAVING and WINDOW are unsupported")
	case s.LimitOffset != nil || s.LimitOption == pg.LimitOption_LIMIT_OPTION_WITH_TIES:
		return nil, errors.New("OFFSET and WITH TIES are unsupported")
	case len(s.TargetList) == 0 || len(s.FromClause) == 0:
		return nil, errors.New("SELECT requires a target list and FROM")
	}

	q := new(sqlast.Select)
	for _, n := range s.TargetList {
		t := n.GetResTarget()
		e, err := expr(t.Val)
		if err != nil {
			return nil, fmt.Errorf("SELECT: %w", err)
		}
		q.Targets = append(q.Targets, sqlast.Target{Expr: e, Alias: t.Name})
	}
	for _, n := range s.FromClause {
		if err := from(q, n); err != nil {
			return nil, err
		}
	}
	if s.WhereClause != nil {
		where, err := expr(s.WhereClause)
		if err != nil {
			return nil, fmt.Errorf("WHERE: %w", err)
		}
		q.Where = where
	}
	for _, n := range s.GroupClause {
		e, err := expr(n)
		if err != nil {
			return nil, fmt.Errorf("GROUP BY: %w", err)
		}
		q.GroupBy = append(q.GroupBy, e)
	}
	for _, n := range s.SortClause {
		order := n.GetSortBy()
		if order.SortbyDir == pg.SortByDir_SORTBY_USING || order.SortbyNulls != pg.SortByNulls_SORTBY_NULLS_DEFAULT {
			return nil, errors.New("ORDER BY supports only ASC or DESC")
		}
		e, err := expr(order.Node)
		if err != nil {
			return nil, fmt.Errorf("ORDER BY: %w", err)
		}
		q.OrderBy = append(q.OrderBy, sqlast.Order{Expr: e, Desc: order.SortbyDir == pg.SortByDir_SORTBY_DESC})
	}
	if s.LimitCount != nil {
		e, err := expr(s.LimitCount)
		if err != nil || e.Op != "int" {
			return nil, errors.New("LIMIT requires a nonnegative integer literal")
		}
		limit, err := strconv.ParseInt(e.Text, 10, 64)
		if err != nil || limit < 0 {
			return nil, errors.New("LIMIT must fit in a nonnegative int64")
		}
		q.Limit = &limit
	}
	return q, nil
}

func from(q *sqlast.Select, n *pg.Node) error {
	if t := n.GetRangeVar(); t != nil {
		if t.Catalogname != "" || t.Schemaname != "" || !t.Inh || len(t.Alias.GetColnames()) != 0 {
			return errors.New("FROM supports unqualified table names with optional aliases")
		}
		q.From = append(q.From, sqlast.Table{Name: t.Relname, Alias: t.Alias.GetAliasname()})
		return nil
	}
	j := n.GetJoinExpr()
	if j == nil || j.Jointype != pg.JoinType_JOIN_INNER || j.Quals == nil || j.Alias != nil {
		return errors.New("FROM supports tables and inner JOIN ... ON only")
	}
	// Only the two subtrees of this JOIN are visible to its ON clause.
	start := len(q.From)
	if err := from(q, j.Larg); err != nil {
		return err
	}
	if err := from(q, j.Rarg); err != nil {
		return err
	}
	on, err := expr(j.Quals)
	if err != nil {
		return fmt.Errorf("JOIN ON: %w", err)
	}
	q.Joins = append(q.Joins, sqlast.JoinCondition{Tables: q.From[start:], On: on})
	return nil
}
