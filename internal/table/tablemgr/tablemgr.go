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

func NewTableMgr(ctx context.Context, isNew bool, tx *tx.TransactionMgr) *TableMgr {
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

	if isNew {
	}

	return &TableMgr{tcatLayout, fcatLayout}
}

func (tblMgr *TableMgr) CreateTable(ctx context.Context, tblname string, schema *record.Schema, tx *tx.TransactionMgr) error {
	layout := record.NewLayOut(schema)
	tcat, err := tablescan.NewTableScan(ctx, tx, tblTableName, tblMgr.tcatLayout)
	if err != nil {
		return fmt.Errorf("could not NewTableScan: %w", err)
	}
	if err := tcat.Insert(ctx); err != nil {
		return fmt.Errorf("could not Insert: %w", err)
	}
	if err := tcat.SetString(ctx, tblColumnName, tblname); err != nil {
		return fmt.Errorf("could not SetString: %w", err)
	}
	if err := tcat.SetInt(ctx, tblSlotSizeColumnName, layout.SlotSize()); err != nil {
		return fmt.Errorf("could not SetInt: %w", err)
	}

	tcat.Close(ctx)

	fcat, err := tablescan.NewTableScan(ctx, tx, fldTableName, tblMgr.fcatLayout)
	if err != nil {
		return fmt.Errorf("could not NewTableScan: %w", err)
	}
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
		if err := fcat.SetInt(ctx, tblLenColumnName, int32(schema.Length(fldname))); err != nil {
			return fmt.Errorf("could not SetInt: %w", err)
		}
		if err := fcat.SetInt(ctx, tblOffsetColumnName, layout.Offset(fldname)); err != nil {
			return fmt.Errorf("could not SetInt: %w", err)
		}
	}
	fcat.Close(ctx)

	return nil
}

func (tblMgr *TableMgr) GetLayout(ctx context.Context, tblname string, tx *tx.TransactionMgr) (*record.Layout, error) {
	tcat, err := tablescan.NewTableScan(ctx, tx, tblTableName, tblMgr.tcatLayout)
	if err != nil {
		return nil, fmt.Errorf("could not NewTableScan: %w", err)
	}

	size := int32(-1)
	tcatHasNext, err := tcat.Next(ctx)
	if err != nil {
		return nil, fmt.Errorf("could not Next: %w", err)
	}
	for tcatHasNext {
		tcatTblName, err := tcat.GetString(ctx, tblColumnName)
		if err != nil {
			return nil, fmt.Errorf("cound not GetString: %w", err)
		}

		if tcatTblName == tblname {
			size, err = tcat.GetInt(ctx, tblSlotSizeColumnName)
			break
		}
		tcatHasNext, err = tcat.Next(ctx)
		if err != nil {
			return nil, fmt.Errorf("could not Next: %w", err)
		}
	}
	tcat.Close(ctx)

	sch := record.NewSchema()
	offsets := make(map[string]int32)
	fcat, err := tablescan.NewTableScan(ctx, tx, fldTableName, tblMgr.fcatLayout)
	if err != nil {
		return nil, fmt.Errorf("cound not NewTableScan: %w", err)
	}

	fcatHasNext, err := fcat.Next(ctx)
	if err != nil {
		return nil, fmt.Errorf("cound not HasNext: %w", err)
	}
	for fcatHasNext {
		fcatTblName, err := fcat.GetString(ctx, tblColumnName)
		if err != nil {
			return nil, fmt.Errorf("cound not GetString: %w", err)
		}
		if fcatTblName == tblname {
			fldname, err := fcat.GetString(ctx, tblFieldColumnName)
			if err != nil {
				return nil, fmt.Errorf("cound not GetString")
			}
			fldtype, err := fcat.GetInt(ctx, tblTypeColumnName)
			if err != nil {
				return nil, fmt.Errorf("cound not GetString")
			}
			fldLen, err := fcat.GetInt(ctx, tblLenColumnName)
			if err != nil {
				return nil, fmt.Errorf("cound not GetString")
			}
			offset, err := fcat.GetInt(ctx, tblOffsetColumnName)
			if err != nil {
				return nil, fmt.Errorf("cound not GetString")
			}

			offsets[fldname] = offset
			sch.AddField(fldname, record.FieldType(fldtype), fldLen)
		}

		fcatHasNext, err = fcat.Next(ctx)
		if err != nil {
			return nil, fmt.Errorf("cound not HasNext: %w", err)
		}
	}
	fcat.Close(ctx)

	return record.NewLayOutFromCatalog(sch, offsets, size), nil
}
