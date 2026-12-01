package sqlserver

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
			name: "insert uses idempotent merge",
			event: event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{
				"id": 7, "name": "Lan", "note": nil,
			}),
			wantQuery: "MERGE INTO [users] WITH (HOLDLOCK) AS target USING (VALUES (@p1, @p2, @p3)) AS source ([id], [name], [note]) ON target.[id] = source.[id] WHEN MATCHED THEN UPDATE SET [name] = source.[name], [note] = source.[note] WHEN NOT MATCHED THEN INSERT ([id], [name], [note]) VALUES (source.[id], source.[name], source.[note]);",
			wantArgs:  []any{float64(7), "Lan", nil},
		},
		{
			name: "insert containing only keys remains replay safe",
			event: event(pb.Action_INSERT, "memberships", []string{"team_id", "user_id"}, nil, map[string]any{
				"user_id": 4, "team_id": 2,
			}),
			wantQuery: "MERGE INTO [memberships] WITH (HOLDLOCK) AS target USING (VALUES (@p1, @p2)) AS source ([team_id], [user_id]) ON target.[team_id] = source.[team_id] AND target.[user_id] = source.[user_id] WHEN NOT MATCHED THEN INSERT ([team_id], [user_id]) VALUES (source.[team_id], source.[user_id]);",
			wantArgs:  []any{float64(2), float64(4)},
		},
		{
			name: "insert without a key is a regular insert",
			event: event(pb.Action_INSERT, "audit", nil, nil, map[string]any{
				"message": "created",
			}),
			wantQuery: "INSERT INTO [audit] ([message]) VALUES (@p1);",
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
			wantQuery: "UPDATE [memberships] SET [role] = @p1, [team_id] = @p2, [user_id] = @p3 WHERE [team_id] = @p4 AND [user_id] = @p5;",
			wantArgs:  []any{"owner", float64(2), float64(3), float64(1), float64(3)},
		},
		{
			name: "delete quotes identifiers",
			event: event(
				pb.Action_DELETE,
				"order]items",
				[]string{"select"},
				map[string]any{"select": "A-1"},
				nil,
			),
			wantQuery: "DELETE FROM [order]]items] WHERE [select] = @p1;",
			wantArgs:  []any{"A-1"},
		},
		{
			name:      "commit is ignored",
			event:     &pb.ChangeEvent{Action: pb.Action_COMMIT},
			wantQuery: "",
			wantArgs:  nil,
		},
		{
			name: "missing insert key is ignored safely",
			event: event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{
				"name": "Lan",
			}),
			wantQuery: "",
			wantArgs:  nil,
		},
		{
			name: "missing delete key is ignored safely",
			event: event(pb.Action_DELETE, "users", []string{"id"}, map[string]any{
				"name": "Lan",
			}, nil),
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

func TestSQLServerSinkIsRegistered(t *testing.T) {
	registered := false
	for _, sink := range sinks.ListRegistered() {
		if sink.Type == "sqlserver" {
			registered = sink.Metadata.DisplayName == "SQL Server" && sink.Metadata.URLTemplate != ""
			break
		}
	}
	if !registered {
		t.Fatal("SQL Server sink metadata was not registered")
	}
}

func TestBuilderBuildBatch(t *testing.T) {
	builder := &Builder{}

	t.Run("combines compatible keyed inserts into one multi-row merge", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "A"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 2, "name": "B"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 3, "name": nil}),
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 1 || len(args) != 1 {
			t.Fatalf("expected 1 merged statement, got %d queries / %d args", len(queries), len(args))
		}
		wantQuery := "MERGE INTO [users] WITH (HOLDLOCK) AS target USING (VALUES (@p1, @p2), (@p3, @p4), (@p5, @p6)) AS source ([id], [name]) ON target.[id] = source.[id] WHEN MATCHED THEN UPDATE SET [name] = source.[name] WHEN NOT MATCHED THEN INSERT ([id], [name]) VALUES (source.[id], source.[name]);"
		if queries[0] != wantQuery {
			t.Fatalf("query mismatch\n got: %s\nwant: %s", queries[0], wantQuery)
		}
		wantArgs := []any{float64(1), "A", float64(2), "B", float64(3), nil}
		if !reflect.DeepEqual(args[0], wantArgs) {
			t.Fatalf("args mismatch\n got: %#v\nwant: %#v", args[0], wantArgs)
		}
	})

	t.Run("splits duplicate primary keys to avoid SQL Server error 8672", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "first"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "replay"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 2, "name": "second"}),
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 2 {
			t.Fatalf("expected duplicate PK to split into 2 MERGE statements, got %d", len(queries))
		}
		if len(args[0]) != 2 || len(args[1]) != 4 {
			t.Fatalf("unexpected arg splits: %d and %d", len(args[0]), len(args[1]))
		}
	})

	t.Run("preserves exact ordering across mixed DML actions", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 1, "name": "A"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 2, "name": "B"}),
			event(pb.Action_UPDATE, "users", []string{"id"}, map[string]any{"id": 1}, map[string]any{"id": 1, "name": "A2"}),
			event(pb.Action_INSERT, "users", []string{"id"}, nil, map[string]any{"id": 3, "name": "C"}),
			event(pb.Action_DELETE, "users", []string{"id"}, map[string]any{"id": 2}, nil),
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 4 || len(args) != 4 {
			t.Fatalf("expected 4 statements (2-row merge, update, 1-row merge, delete), got %d", len(queries))
		}
		if len(args[0]) != 4 {
			t.Fatalf("first statement should contain 2 rows (4 args), got %d", len(args[0]))
		}
	})

	t.Run("combines keyless inserts into multi-row insert", func(t *testing.T) {
		events := []*pb.ChangeEvent{
			event(pb.Action_INSERT, "audit", nil, nil, map[string]any{"msg": "a"}),
			event(pb.Action_INSERT, "audit", nil, nil, map[string]any{"msg": "b"}),
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 1 {
			t.Fatalf("expected 1 statement, got %d", len(queries))
		}
		want := "INSERT INTO [audit] ([msg]) VALUES (@p1), (@p2);"
		if queries[0] != want {
			t.Fatalf("got %s, want %s", queries[0], want)
		}
		if !reflect.DeepEqual(args[0], []any{"a", "b"}) {
			t.Fatalf("unexpected args: %#v", args[0])
		}
	})

	t.Run("splits batches exceeding maxBatchParams", func(t *testing.T) {
		// 2 columns per row -> maxBatchRows (1000) hits 2000 params -> 1005 rows should split into 2 statements.
		events := make([]*pb.ChangeEvent, 1005)
		for i := range events {
			events[i] = event(pb.Action_INSERT, "items", []string{"id"}, nil, map[string]any{"id": i + 1, "val": "x"})
		}
		queries, args := builder.BuildBatch(events)
		if len(queries) != 2 {
			t.Fatalf("expected 2 statements for 1005 rows, got %d", len(queries))
		}
		if len(args[0]) != 2000 || len(args[1]) != 10 {
			t.Fatalf("unexpected param split: %d and %d", len(args[0]), len(args[1]))
		}
	})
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
