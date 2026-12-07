package postgres

import (
	"encoding/json"
	"reflect"
	"testing"

	"my-cdc/internal/models"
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
			name: "insert uses idempotent upsert with quoted identifiers",
			event: event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{
				"id": 7, "name": "Lan", "note": nil,
			}),
			wantQuery: `INSERT INTO "users" ("id", "name", "note") VALUES ($1, $2, $3) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name", "note" = EXCLUDED."note";`,
			wantArgs:  []any{float64(7), "Lan", nil},
		},
		{
			name: "insert containing only keys uses do nothing",
			event: event(pb.Action_INSERT, "memberships", []string{"team_id", "user_id"}, nil, map[string]any{
				"user_id": 4, "team_id": 2,
			}),
			wantQuery: `INSERT INTO "memberships" ("team_id", "user_id") VALUES ($1, $2) ON CONFLICT ("team_id", "user_id") DO NOTHING;`,
			wantArgs:  []any{float64(2), float64(4)},
		},
		{
			name: "insert without a key is a regular insert",
			event: event(pb.Action_INSERT, "audit", nil, nil, map[string]any{
				"message": "created",
			}),
			wantQuery: `INSERT INTO "audit" ("message") VALUES ($1);`,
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
			wantQuery: `UPDATE "memberships" SET "role" = $1, "team_id" = $2, "user_id" = $3 WHERE "team_id" = $4 AND "user_id" = $5;`,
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
			wantQuery: `UPDATE "users" SET "id" = $1, "name" = $2 WHERE "id" = $3;`,
			wantArgs:  []any{float64(7), "Lan", float64(7)},
		},
		{
			name: "delete quotes special identifiers",
			event: event(
				pb.Action_DELETE,
				`order"items`,
				[]string{"select"},
				map[string]any{"select": "A-1"},
				nil,
			),
			wantQuery: `DELETE FROM "order""items" WHERE "select" = $1;`,
			wantArgs:  []any{"A-1"},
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

func TestBuilderBuildBatchAndDecoded(t *testing.T) {
	builder := &Builder{}

	t.Run("combines compatible inserts into multi-row upsert using decoded rows", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			{Action: pb.Action_INSERT, Table: "users", KeyNames: []string{"id"}},
			{Action: pb.Action_INSERT, Table: "users", KeyNames: []string{"id"}},
			{Action: pb.Action_INSERT, Table: "users", KeyNames: []string{"id"}},
		}
		decoded := []models.DecodedRow{
			{After: []models.ColumnValue{{Name: "id", Value: "1"}, {Name: "name", Value: "A"}}},
			{After: []models.ColumnValue{{Name: "id", Value: "2"}, {Name: "name", Value: "B"}}},
			{After: []models.ColumnValue{{Name: "id", Value: "3"}, {Name: "name", Value: nil}}},
		}
		queries, args := builder.BuildDecodedBatch(events, decoded)
		if len(queries) != 1 || len(args) != 1 {
			t.Fatalf("expected 1 batched upsert, got %d", len(queries))
		}
		want := `INSERT INTO "users" ("id", "name") VALUES ($1, $2), ($3, $4), ($5, $6) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name";`
		if queries[0] != want {
			t.Fatalf("query mismatch\n got: %s\nwant: %s", queries[0], want)
		}
		wantArgs := []any{"1", "A", "2", "B", "3", nil}
		if !reflect.DeepEqual(args[0], wantArgs) {
			t.Fatalf("args mismatch\n got: %#v\nwant: %#v", args[0], wantArgs)
		}
	})

	t.Run("splits duplicate primary keys to prevent SQLSTATE 21000", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "v1"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "v2"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 2, "name": "other"}),
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 2 {
			t.Fatalf("expected 2 statements after duplicate PK split, got %d", len(queries))
		}
		if len(args[0]) != 2 || len(args[1]) != 4 {
			t.Fatalf("unexpected arg counts: %d and %d", len(args[0]), len(args[1]))
		}
	})

	t.Run("preserves order across mixed DML", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "A"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 2, "name": "B"}),
			event(pb.Action_UPDATE, "users", []string{"id"}, map[string]any{"id": 1}, map[string]any{"id": 1, "name": "A2"}),
			event(pb.Action_DELETE, "users", []string{"id"}, map[string]any{"id": 2}, nil),
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 3 || len(args) != 3 {
			t.Fatalf("expected 3 statements (2-row insert, update, delete), got %d", len(queries))
		}
		if len(args[0]) != 4 {
			t.Fatalf("expected 4 args in 2-row insert, got %d", len(args[0]))
		}
	})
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
