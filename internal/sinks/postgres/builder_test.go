package postgres

import (
	"encoding/json"
	"reflect"
	"testing"

	"my-cdc/internal/pb"
	"my-cdc/internal/sinks"
)

func TestBuilderBuildQuery(t *testing.T) {
	tests := []struct {
		name      string
		event     *pb.ChangeEvent
		wantQuery string
		wantArgs  []any
	}{
		{
			name: "insert uses idempotent upsert",
			event: event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{
				"id": 7, "name": "Lan", "note": nil,
			}),
			wantQuery: "INSERT INTO users (id, name, note) VALUES ($1, $2, $3) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, note = EXCLUDED.note;",
			wantArgs:  []any{float64(7), "Lan", nil},
		},
		{
			name: "insert containing only keys uses do nothing",
			event: event(pb.Action_INSERT, "memberships", []string{"team_id", "user_id"}, nil, map[string]any{
				"user_id": 4, "team_id": 2,
			}),
			wantQuery: "INSERT INTO memberships (team_id, user_id) VALUES ($1, $2) ON CONFLICT (team_id, user_id) DO NOTHING;",
			wantArgs:  []any{float64(2), float64(4)},
		},
		{
			name: "insert without a key is a regular insert",
			event: event(pb.Action_INSERT, "audit", nil, nil, map[string]any{
				"message": "created",
			}),
			wantQuery: "INSERT INTO audit (message) VALUES ($1);",
			wantArgs:  []any{"created"},
		},
		{
			name: "update uses the old composite key",
			event: event(
				pb.Action_UPDATE,
				"memberships",
				[]string{"team_id", "user_id"},
				map[string]any{"team_id": 1, "user_id": 3},
				map[string]any{"role": "owner", "team_id": 2, "user_id": 3},
			),
			wantQuery: "UPDATE memberships SET role = $1, team_id = $2, user_id = $3 WHERE team_id = $4 AND user_id = $5;",
			wantArgs:  []any{"owner", float64(2), float64(3), float64(1), float64(3)},
		},
		{
			name: "update falls back to after key when before is absent",
			event: event(
				pb.Action_UPDATE,
				"users",
				[]string{"id"},
				nil,
				map[string]any{"id": 7, "name": "Lan"},
			),
			wantQuery: "UPDATE users SET id = $1, name = $2 WHERE id = $3;",
			wantArgs:  []any{float64(7), "Lan", float64(7)},
		},
		{
			name: "delete uses primary key from before",
			event: event(
				pb.Action_DELETE,
				"users",
				[]string{"id"},
				map[string]any{"id": 7},
				nil,
			),
			wantQuery: "DELETE FROM users WHERE id = $1;",
			wantArgs:  []any{float64(7)},
		},
		{
			name:      "commit is ignored",
			event:     &pb.ChangeEvent{Action: pb.Action_COMMIT},
			wantQuery: "",
			wantArgs:  nil,
		},
		{
			name: "update without keys is ignored",
			event: event(pb.Action_UPDATE, "users", nil, nil, map[string]any{
				"name": "Lan",
			}),
			wantQuery: "",
			wantArgs:  nil,
		},
		{
			name:      "delete without before payload is ignored",
			event:     event(pb.Action_DELETE, "users", []string{"id"}, nil, nil),
			wantQuery: "",
			wantArgs:  nil,
		},
	}

	builder := &Builder{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, args := builder.BuildQuery(tt.event)
			if query != tt.wantQuery {
				t.Fatalf("query mismatch\n got: %s\nwant: %s", query, tt.wantQuery)
			}
			if !reflect.DeepEqual(args, tt.wantArgs) {
				t.Fatalf("args mismatch\n got: %#v\nwant: %#v", args, tt.wantArgs)
			}
		})
	}
}

func TestPostgresSinkIsRegistered(t *testing.T) {
	registered := false
	for _, sink := range sinks.ListRegistered() {
		if sink.Type == "postgres" {
			registered = sink.Metadata.DisplayName == "PostgreSQL" && sink.Metadata.URLTemplate != ""
			break
		}
	}
	if !registered {
		t.Fatal("PostgreSQL sink metadata was not registered")
	}
}

func event(action pb.Action, table string, keyNames []string, before, after map[string]any) *pb.ChangeEvent {
	return &pb.ChangeEvent{
		Action:   action,
		Table:    table,
		KeyNames: keyNames,
		Before:   marshal(before),
		After:    marshal(after),
	}
}

func marshal(value map[string]any) []byte {
	if value == nil {
		return nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return data
}
