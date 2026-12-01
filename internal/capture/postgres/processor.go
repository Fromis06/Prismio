package postgres

import (
	"log/slog"
	"sort"

	"my-cdc/internal/config"
	"my-cdc/internal/models"
	"my-cdc/internal/pb"
	"my-cdc/internal/sinks"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

// sourceTypeName matches this driver's config and registry name.
const sourceTypeName = "postgres"

// relationMeta caches per-table metadata parsed once per RelationMessage so
// individual rows avoid re-scanning primary-key flags and sorting column names.
type relationMeta struct {
	rel         *pglogrepl.RelationMessage
	keyNames    []string
	sortedOrder []int
}

// Processor turns WAL packets into event bags.
type Processor struct {
	Config      *config.AppConfig
	TargetSink  sinks.Pipeline
	decodedSink sinks.DecodedPipeline
	Counts      *models.EventsCount

	relations  map[uint32]*relationMeta // Table metadata by relation id.
	bag        []*pb.ChangeEvent        // Events waiting to be sent.
	decodedBag []models.DecodedRow      // Parallel pre-decoded rows when TargetSink supports decoded fast-path.
}

func NewProcessor(cfg *config.AppConfig, targetSink sinks.Pipeline, counts *models.EventsCount) *Processor {
	p := &Processor{
		Config:     cfg,
		TargetSink: targetSink,
		Counts:     counts,
		relations:  make(map[uint32]*relationMeta),
		bag:        getPooledEventBag(),
	}
	if ds, ok := targetSink.(sinks.DecodedPipeline); ok {
		p.decodedSink = ds
		if ds.SupportsDecoded() {
			p.decodedBag = getPooledDecodedBag()
		}
	}
	return p
}

func getPooledEventBag() []*pb.ChangeEvent {
	if v := models.ChangeEventBagPool.Get(); v != nil {
		return v.([]*pb.ChangeEvent)[:0]
	}
	return make([]*pb.ChangeEvent, 0, 1024)
}

func getPooledDecodedBag() []models.DecodedRow {
	if v := models.DecodedRowBagPool.Get(); v != nil {
		return v.([]models.DecodedRow)[:0]
	}
	return make([]models.DecodedRow, 0, 1024)
}

func (p *Processor) useDecodedFastPath() bool {
	return p.decodedSink != nil && p.decodedSink.SupportsDecoded()
}

func (p *Processor) flushBag() {
	if p.useDecodedFastPath() {
		_ = p.decodedSink.WriteDecodedBatch(p.bag, p.decodedBag)
		p.bag = getPooledEventBag()
		p.decodedBag = getPooledDecodedBag()
		return
	}
	_ = p.TargetSink.WriteBatch(p.bag)
	p.bag = getPooledEventBag()
}

func buildRelationMeta(rel *pglogrepl.RelationMessage) *relationMeta {
	var keyNames []string
	sortedOrder := make([]int, len(rel.Columns))
	for i, col := range rel.Columns {
		sortedOrder[i] = i
		if col.Flags == 1 { // 1 is the flag indicating a Primary Key in pglogrepl
			keyNames = append(keyNames, col.Name)
		}
	}
	sort.Slice(sortedOrder, func(i, j int) bool {
		return rel.Columns[sortedOrder[i]].Name < rel.Columns[sortedOrder[j]].Name
	})
	return &relationMeta{
		rel:         rel,
		keyNames:    keyNames,
		sortedOrder: sortedOrder,
	}
}

// ProcessRawBytes handles one WAL packet.
func (p *Processor) ProcessRawBytes(walData []byte, currentLSN pglogrepl.LSN) {
	logicalMsg, err := pglogrepl.Parse(walData)
	if err != nil {
		slog.Warn("Could not parse WAL message", "error", err)
		return
	}

	switch event := logicalMsg.(type) {
	case *pglogrepl.RelationMessage:
		p.relations[event.RelationID] = buildRelationMeta(event)

	case *pglogrepl.BeginMessage:
		// Begin has no event data.

	case *pglogrepl.InsertMessage, *pglogrepl.UpdateMessage, *pglogrepl.DeleteMessage:
		var action pb.Action
		var relID uint32
		var oldTuple, newTuple *pglogrepl.TupleData

		switch e := event.(type) {
		case *pglogrepl.InsertMessage:
			action, relID, newTuple = pb.Action_INSERT, e.RelationID, e.Tuple
			p.Counts.InsertCount.Add(1)
		case *pglogrepl.UpdateMessage:
			action, relID = pb.Action_UPDATE, e.RelationID
			oldTuple, newTuple = e.OldTuple, e.NewTuple
			p.Counts.UpdateCount.Add(1)
		case *pglogrepl.DeleteMessage:
			action, relID, oldTuple = pb.Action_DELETE, e.RelationID, e.OldTuple
			p.Counts.DeleteCount.Add(1)
		}

		meta, ok := p.relations[relID]
		if !ok {
			slog.Warn("Metadata not found for relation, skipping event", "relation_id", relID)
			return
		}

		offset := &pb.Checkpoint{Offset: &pb.Checkpoint_Lsn{Lsn: uint64(currentLSN)}}
		if p.useDecodedFastPath() {
			var beforeCols, afterCols []models.ColumnValue
			if oldTuple != nil {
				beforeCols = p.decodeTupleToColumns(meta, oldTuple)
			}
			if newTuple != nil {
				afterCols = p.decodeTupleToColumns(meta, newTuple)
			}
			p.bag = append(p.bag, &pb.ChangeEvent{
				SourceType: sourceTypeName,
				Action:     action,
				Schema:     meta.rel.Namespace,
				Table:      meta.rel.RelationName,
				KeyNames:   meta.keyNames,
				Offset:     offset,
			})
			p.decodedBag = append(p.decodedBag, models.DecodedRow{
				Before: beforeCols,
				After:  afterCols,
			})
		} else {
			var beforeMap, afterMap map[string]any
			if oldTuple != nil {
				beforeMap = p.decodeTupleToMap(meta.rel, oldTuple)
			}
			if newTuple != nil {
				afterMap = p.decodeTupleToMap(meta.rel, newTuple)
			}
			changeEvent := models.BuildChangeEvent(
				sourceTypeName,
				action,
				meta.rel.Namespace,
				meta.rel.RelationName,
				meta.keyNames,
				beforeMap,
				afterMap,
				offset,
			)
			p.bag = append(p.bag, changeEvent)
		}

		standardSize := p.Config.Bag.BagMaxSize.Load()
		multiplier := p.Config.Bag.BagMaxMultiple.Load()
		maxAllowedLimit := standardSize * int64(multiplier)

		if int64(len(p.bag)) >= maxAllowedLimit {
			p.flushBag()
		}

	case *pglogrepl.CommitMessage:
		// Use TransactionEndLSN or Postgres won't move the checkpoint.
		commitLSN := uint64(event.TransactionEndLSN)

		if len(p.bag) > 0 {
			p.bag[len(p.bag)-1].Offset = &pb.Checkpoint{Offset: &pb.Checkpoint_Lsn{Lsn: commitLSN}}
		} else {
			p.bag = append(p.bag, &pb.ChangeEvent{
				SourceType: sourceTypeName,
				Action:     pb.Action_COMMIT,
				Offset:     &pb.Checkpoint{Offset: &pb.Checkpoint_Lsn{Lsn: commitLSN}},
			})
			if p.useDecodedFastPath() {
				p.decodedBag = append(p.decodedBag, models.DecodedRow{})
			}
		}
		p.flushBag()
	}
}

func decodeColumnValue(colMeta *pglogrepl.RelationMessageColumn, colData *pglogrepl.TupleDataColumn) (any, bool) {
	switch colData.DataType {
	case 'n': // 'n' = Null
		return nil, true
	case 'u': // Unchanged TOAST value.
		return nil, false
	case 't', 'b': // Text or binary payload.
		// Preserve booleans using the column type, not the string contents:
		// SQL Server BIT does not accept pgoutput's text "t"/"f" values.
		// A TEXT column containing "t" or "f" must remain text.
		if colMeta.DataType == pgtype.BoolOID {
			format := int16(pgtype.TextFormatCode)
			if colData.DataType == 'b' {
				format = pgtype.BinaryFormatCode
			}
			value, err := (pgtype.BoolCodec{}).DecodeValue(nil, colMeta.DataType, format, colData.Data)
			if err == nil {
				return value, true
			}
		}
		// Other pgoutput values remain text for destination-side casting.
		return string(colData.Data), true
	default:
		return nil, false
	}
}

// decodeTupleToColumns extracts columns directly in pre-sorted column-name order
// without allocating a Go map or running JSON serialization.
func (p *Processor) decodeTupleToColumns(meta *relationMeta, tuple *pglogrepl.TupleData) []models.ColumnValue {
	if tuple == nil {
		return nil
	}
	numCols := len(tuple.Columns)
	if len(meta.rel.Columns) < numCols {
		numCols = len(meta.rel.Columns)
	}

	cols := make([]models.ColumnValue, 0, numCols)
	for _, idx := range meta.sortedOrder {
		if idx >= numCols {
			continue
		}
		colMeta := meta.rel.Columns[idx]
		val, present := decodeColumnValue(colMeta, tuple.Columns[idx])
		if !present {
			continue
		}
		cols = append(cols, models.ColumnValue{Name: colMeta.Name, Value: val})
	}
	return cols
}

// decodeTupleToMap maps tuple values to column names.
func (p *Processor) decodeTupleToMap(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) map[string]any {
	if tuple == nil {
		return nil
	}

	result := make(map[string]any, len(tuple.Columns))

	numCols := len(tuple.Columns)
	if len(rel.Columns) < numCols {
		numCols = len(rel.Columns)
	}

	for i := 0; i < numCols; i++ {
		colMeta := rel.Columns[i]
		val, present := decodeColumnValue(colMeta, tuple.Columns[i])
		if present {
			result[colMeta.Name] = val
		}
	}

	return result
}
