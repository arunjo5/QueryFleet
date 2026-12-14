// Package planwire translates bound QueryFleet plans to protobuf and back.
package planwire

import (
	"errors"
	"fmt"
	"slices"

	"queryfleet/internal/planner"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/sqlast"
	"queryfleet/internal/storage"
	"queryfleet/internal/stream"
)

func Encode(p *planner.PhysicalPlan) (*pb.PhysicalPlan, error) {
	if p == nil || p.Output == nil {
		return nil, errors.New("plan requires an output schema")
	}
	schema, err := stream.EncodeSchema(p.Output)
	if err != nil {
		return nil, err
	}
	out := &pb.PhysicalPlan{OutputSchema: schema, Limit: p.Limit}

	// Assign IDs after children. Reusing a node across SELECT and ORDER BY
	// must preserve its identity because aggregation binds slots by pointer.
	ids := make(map[*sqlast.Expr]uint32)
	var id func(*sqlast.Expr) uint32
	id = func(e *sqlast.Expr) uint32 {
		if e == nil {
			return 0
		}
		if n, seen := ids[e]; seen {
			return n
		}
		ids[e] = 0 // Re-entering an active node produces an invalid child ID.
		wire := &pb.Expr{Op: e.Op, Table: e.Table, Text: e.Text}
		for _, arg := range e.Args {
			wire.Args = append(wire.Args, id(arg))
		}
		out.Expressions = append(out.Expressions, wire)
		ids[e] = uint32(len(out.Expressions))
		return ids[e]
	}
	scan := func(s planner.Scan) *pb.Scan {
		w := &pb.Scan{Table: s.Table.Name, Alias: s.Table.Alias, Columns: slices.Clone(s.Columns), Filter: id(s.Filter),
			FileGroups: slices.Clone(s.Layout.FileGroups), Rows: s.Layout.Rows}
		if r := s.Range; r != nil {
			w.Prune = &pb.Range{Column: r.Column, Min: r.Min, Max: r.Max}
		}
		return w
	}
	out.First = scan(p.First)
	for _, join := range p.Joins {
		w := &pb.HashJoin{Right: scan(join.Right), BuildLeft: join.BuildLeft}
		for _, k := range join.Keys {
			w.Keys = append(w.Keys, &pb.JoinKey{Left: id(k.Left), Right: id(k.Right)})
		}
		out.Joins = append(out.Joins, w)
	}
	out.Residual = id(p.Residual)
	for _, g := range p.GroupBy {
		out.GroupBy = append(out.GroupBy, id(g))
	}
	for _, a := range p.Aggregates {
		out.Aggregates = append(out.Aggregates, id(a))
	}
	for _, o := range p.OrderBy {
		out.OrderBy = append(out.OrderBy, &pb.Order{Expr: id(o.Expr), Desc: o.Desc})
	}
	for _, t := range p.Targets {
		out.Targets = append(out.Targets, &pb.Target{Expr: id(t.Expr), Alias: t.Alias})
	}
	if err := validate(out, p.Output.NumFields()); err != nil {
		return nil, err
	}
	return out, nil
}

func Decode(w *pb.PhysicalPlan) (*planner.PhysicalPlan, error) {
	if len(w.GetOutputSchema()) == 0 {
		return nil, errors.New("plan requires an output schema")
	}
	output, err := stream.DecodeSchema(w.OutputSchema)
	if err != nil {
		return nil, fmt.Errorf("output schema: %w", err)
	}
	if err := validate(w, output.NumFields()); err != nil {
		return nil, err
	}
	nodes := make([]*sqlast.Expr, len(w.Expressions)+1)
	for i, e := range w.Expressions {
		n := &sqlast.Expr{Op: e.Op, Table: e.Table, Text: e.Text}
		for _, arg := range e.Args {
			n.Args = append(n.Args, nodes[arg])
		}
		nodes[i+1] = n
	}
	scan := func(s *pb.Scan) planner.Scan {
		out := planner.Scan{Table: sqlast.Table{Name: s.Table, Alias: s.Alias}, Columns: slices.Clone(s.Columns), Filter: nodes[s.Filter],
			Layout: storage.Layout{FileGroups: slices.Clone(s.FileGroups), Rows: s.Rows}}
		if r := s.Prune; r != nil {
			out.Range = &storage.Range{Column: r.Column, Min: r.Min, Max: r.Max}
		}
		return out
	}
	p := &planner.PhysicalPlan{First: scan(w.First), Residual: nodes[w.Residual], Limit: w.Limit, Output: output}
	for _, join := range w.Joins {
		j := planner.HashJoin{Right: scan(join.Right), BuildLeft: join.BuildLeft}
		for _, key := range join.Keys {
			j.Keys = append(j.Keys, planner.JoinKey{Left: nodes[key.Left], Right: nodes[key.Right]})
		}
		p.Joins = append(p.Joins, j)
	}
	for _, g := range w.GroupBy {
		p.GroupBy = append(p.GroupBy, nodes[g])
	}
	for _, a := range w.Aggregates {
		p.Aggregates = append(p.Aggregates, nodes[a])
	}
	for _, o := range w.OrderBy {
		p.OrderBy = append(p.OrderBy, sqlast.Order{Expr: nodes[o.Expr], Desc: o.Desc})
	}
	for _, t := range w.Targets {
		p.Targets = append(p.Targets, sqlast.Target{Expr: nodes[t.Expr], Alias: t.Alias})
	}
	return p, nil
}
