package tablemgr

import (
	"context"
	"fmt"

	"github.com/keingoon/simpledb/internal/record"
	"github.com/keingoon/simpledb/internal/table/tablescan"
	"github.com/keingoon/simpledb/internal/trx/tx"
)

const (
	maxName               = 16
	tblColumnName         = "tblname"
	tblFieldColumnName    = "fldname"
	tblSlotSizeColumnName = "slotsize"
	tblTypeColumnName     = "type"
	tblLenColumnName      = "length"
	tblOffsetColumnName   = "offset"
	tblTableName          = "tblcat"
	fldTableName          = "fldcat"
)

type TableMgr struct {
	tcatLayout *record.Layout
	fcatLayout *record.Layout
}

func NewTableMgr(ctx context.Context, isNew bool, tx *tx.TransactionMgr) (*TableMgr, error) {
	tcatSchema := record.NewSchema()
	tcatSchema.AddStringField(tblColumnName, maxName)
	tcatSchema.AddIntField(tblSlotSizeColumnName)
	tcatLayout := record.NewLayOut(tcatSchema)

	fcatSchema := record.NewSchema()
	fcatSchema.AddStringField(tblColumnName, maxName)
	fcatSchema.AddStringField(tblFieldColumnName, maxName)
	fcatSchema.AddIntField(tblTypeColumnName)
	fcatSchema.AddIntField(tblLenColumnName)
	fcatSchema.AddIntField(tblOffsetColumnName)
	fcatLayout := record.NewLayOut(fcatSchema)

	tblMgr := &TableMgr{tcatLayout, fcatLayout}
	if isNew {
		if err := tblMgr.CreateTable(ctx, tblTableName, tcatSchema, tx); err != nil {
			return nil, fmt.Errorf("could not CreateTable: %s, %w", tblTableName, err)
		}
		if err := tblMgr.CreateTable(ctx, fldTableName, fcatSchema, tx); err != nil {
			return nil, fmt.Errorf("could not CreateTable: %s, %w", fldTableName, err)
		}
	}

	return tblMgr, nil
}

func (tblMgr *TableMgr) CreateTable(ctx context.Context, tblname string, schema *record.Schema, tx *tx.TransactionMgr) error {
	layout := record.NewLayOut(schema)
	if err := tblMgr.insertTableSize(ctx, tx, tblname, layout); err != nil {
		return fmt.Errorf("could not insertTableSize: %w", err)
	}
	if err := tblMgr.insertTableSchemaOffsets(ctx, tx, tblname, layout); err != nil {
		return fmt.Errorf("could not insertTableSchemaOffsets: %w", err)
	}
	return nil
}

func (tblMgr *TableMgr) insertTableSize(ctx context.Context, tx *tx.TransactionMgr, tblname string, layout *record.Layout) error {
	tcat, err := tablescan.NewTableScan(ctx, tx, tblTableName, tblMgr.tcatLayout)
	if err != nil {
		return fmt.Errorf("could not NewTableScan: %w", err)
	}
	defer tcat.Close(ctx)

	if err := tcat.Insert(ctx); err != nil {
		return fmt.Errorf("could not Insert: %w", err)
	}
	if err := tcat.SetString(ctx, tblColumnName, tblname); err != nil {
		return fmt.Errorf("could not SetString: %w", err)
	}
	if err := tcat.SetInt(ctx, tblSlotSizeColumnName, layout.SlotSize()); err != nil {
		return fmt.Errorf("could not SetInt: %w", err)
	}
	return nil
}

func (tblMgr *TableMgr) insertTableSchemaOffsets(ctx context.Context, tx *tx.TransactionMgr, tblname string, layout *record.Layout) error {
	fcat, err := tablescan.NewTableScan(ctx, tx, fldTableName, tblMgr.fcatLayout)
	if err != nil {
		return fmt.Errorf("could not NewTableScan: %w", err)
	}
	defer fcat.Close(ctx)

	schema := layout.Schema()
	for _, fldname := range schema.Fields() {
		if err := fcat.Insert(ctx); err != nil {
			return fmt.Errorf("could not Insert: %w", err)
		}
		if err := fcat.SetString(ctx, tblColumnName, tblname); err != nil {
			return fmt.Errorf("could not SetString: %w", err)
		}
		if err := fcat.SetString(ctx, tblFieldColumnName, fldname); err != nil {
			return fmt.Errorf("could not SetString: %w", err)
		}
		if err := fcat.SetInt(ctx, tblTypeColumnName, int32(schema.FldType(fldname))); err != nil {
			return fmt.Errorf("could not SetInt: %w", err)
		}
		if err := fcat.SetInt(ctx, tblLenColumnName, schema.Length(fldname)); err != nil {
			return fmt.Errorf("could not SetInt: %w", err)
		}
		if err := fcat.SetInt(ctx, tblOffsetColumnName, layout.Offset(fldname)); err != nil {
			return fmt.Errorf("could not SetInt: %w", err)
		}
	}
	return nil
}

func (tblMgr *TableMgr) GetLayout(ctx context.Context, tblname string, tx *tx.TransactionMgr) (*record.Layout, error) {
	size, err := tblMgr.getTableSize(ctx, tx, tblname)
	if err != nil {
		return nil, fmt.Errorf("could not getTableSize: %w", err)
	}

	sch, offsets, err := tblMgr.getTableSchemaOffsets(ctx, tx, tblname)
	if err != nil {
		return nil, fmt.Errorf("could not getTableSchemaOffsets: %w", err)
	}

	return record.NewLayOutFromCatalog(sch, offsets, size), nil
}

func (tblMgr *TableMgr) getTableSize(ctx context.Context, tx *tx.TransactionMgr, tblname string) (int32, error) {
	tcat, err := tablescan.NewTableScan(ctx, tx, tblTableName, tblMgr.tcatLayout)
	if err != nil {
		return -1, fmt.Errorf("could not NewTableScan: %w", err)
	}
	defer tcat.Close(ctx)

	for {
		hasNext, err := tcat.Next(ctx)
		if err != nil {
			return -1, fmt.Errorf("could not Next: %w", err)
		}
		if !hasNext {
			break
		}

		tcatTblName, err := tcat.GetString(ctx, tblColumnName)
		if err != nil {
			return -1, fmt.Errorf("could not GetString: %w", err)
		}

		if tcatTblName == tblname {
			size, err := tcat.GetInt(ctx, tblSlotSizeColumnName)
			if err != nil {
				return -1, fmt.Errorf("could not GetInt: %w", err)
			}
			return size, nil
		}
	}
	return -1, nil
}

func (tblMgr *TableMgr) getTableSchemaOffsets(ctx context.Context, tx *tx.TransactionMgr, tblname string) (*record.Schema, map[string]int32, error) {
	sch := record.NewSchema()
	offsets := make(map[string]int32)
	fcat, err := tablescan.NewTableScan(ctx, tx, fldTableName, tblMgr.fcatLayout)
	if err != nil {
		return nil, nil, fmt.Errorf("could not NewTableScan: %w", err)
	}
	defer fcat.Close(ctx)

	for {
		hasNext, err := fcat.Next(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("could not Next: %w", err)
		}
		if !hasNext {
			break
		}

		fcatTblName, err := fcat.GetString(ctx, tblColumnName)
		if err != nil {
			return nil, nil, fmt.Errorf("could not GetString: %w", err)
		}
		if fcatTblName == tblname {
			fldname, err := fcat.GetString(ctx, tblFieldColumnName)
			if err != nil {
				return nil, nil, fmt.Errorf("could not GetString: %w", err)
			}
			fldtype, err := fcat.GetInt(ctx, tblTypeColumnName)
			if err != nil {
				return nil, nil, fmt.Errorf("could not GetInt: %w", err)
			}
			fldLen, err := fcat.GetInt(ctx, tblLenColumnName)
			if err != nil {
				return nil, nil, fmt.Errorf("could not GetInt: %w", err)
			}
			offset, err := fcat.GetInt(ctx, tblOffsetColumnName)
			if err != nil {
				return nil, nil, fmt.Errorf("could not GetInt: %w", err)
			}

			offsets[fldname] = offset
			sch.AddField(fldname, record.FieldType(fldtype), fldLen)
		}
	}
	return sch, offsets, nil
}
