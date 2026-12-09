package sqlast

import "strings"

// String formats expressions for diagnostics and EXPLAIN, never for execution.
func (e *Expr) String() string {
	args := make([]string, len(e.Args))
	for i, a := range e.Args {
		args[i] = a.String()
	}
	switch e.Op {
	case "column", "star":
		name := e.Text
		if e.Op == "star" {
			name = "*"
		}
		if e.Table != "" {
			return e.Table + "." + name
		}
		return name
	case "null":
		return "NULL"
	case "string", "date", "interval":
		prefix := ""
		if e.Op != "string" {
			prefix = strings.ToUpper(e.Op) + " "
		}
		return prefix + "'" + strings.ReplaceAll(e.Text, "'", "''") + "'"
	case "int", "decimal", "bool":
		return e.Text
	case "aggregate":
		if len(args) == 0 {
			args = []string{"*"}
		}
		return e.Text + "(" + strings.Join(args, ", ") + ")"
	case "case":
		s := "CASE"
		for i := 0; i+1 < len(args); i += 2 {
			s += " WHEN " + args[i] + " THEN " + args[i+1]
		}
		return s + " ELSE " + args[len(args)-1] + " END"
	case "in":
		return args[0] + " IN (" + strings.Join(args[1:], ", ") + ")"
	case "between":
		return args[0] + " BETWEEN " + args[1] + " AND " + args[2]
	case "is null", "is not null":
		return args[0] + " " + strings.ToUpper(e.Op)
	}
	if len(args) == 1 {
		return strings.ToUpper(e.Op) + " " + args[0]
	}
	return "(" + strings.Join(args, " "+strings.ToUpper(e.Op)+" ") + ")"
}
