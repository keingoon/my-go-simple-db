package tablemgr

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/keingoon/simpledb/internal/buffer"
	"github.com/keingoon/simpledb/internal/file"
	"github.com/keingoon/simpledb/internal/log"
	"github.com/keingoon/simpledb/internal/record"
	"github.com/keingoon/simpledb/internal/trx/concurrency"
	"github.com/keingoon/simpledb/internal/trx/recovery"
	"github.com/keingoon/simpledb/internal/trx/tx"
)

const (
	blocksize = int32(400)
	logfile   = "logfile"
	tblname   = "T"
	numbuffs  = 8
)

type tsTestEnv struct {
	lockTbl *concurrency.LockTable
	atTbl   *recovery.ActiveTrxTable
	fm      *file.FileMgr
	lm      *log.LogMgr
	bm      *buffer.BufferMgr
	dptTbl  *buffer.DirtyPageTable
}

func newTsTestEnv(t *testing.T) *tsTestEnv {
	t.Helper()
	fm, err := file.NewFileMgr(t.TempDir(), blocksize)
	if err != nil {
		t.Fatalf("FileMgrの生成に失敗した: %v", err)
	}
	lm, err := log.NewLogMgr(fm, logfile)
	if err != nil {
		t.Fatalf("LogMgrの生成に失敗した: %v", err)
	}
	dptTbl := buffer.NewDirtyPageTable()
	bm := buffer.NewBufferMgr(fm, lm, numbuffs, 10, dptTbl)
	return &tsTestEnv{
		lockTbl: concurrency.NewLockTable(),
		atTbl:   recovery.NewActiveTrxTable(),
		fm:      fm,
		lm:      lm,
		bm:      bm,
		dptTbl:  dptTbl,
	}
}

func (e *tsTestEnv) newTx(t *testing.T) *tx.TransactionMgr {
	t.Helper()
	txmgr, err := tx.NewTransactionMgr(e.lockTbl, e.fm, e.lm, e.bm, e.atTbl, e.dptTbl)
	if err != nil {
		t.Fatalf("TransactionMgrの生成に失敗した: %v", err)
	}
	return txmgr
}

func TestTableMgr(t *testing.T) {
	t.Parallel()

	t.Run("GetLayout: AddIntField(\"A\") したテーブルの FldType(\"A\") は Integer である", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		fldType := layout.Schema().FldType("A")
		if fldType != record.Integer {
			t.Fatalf("フィールドの型が %d であるべきだが %d だった", record.Integer, fldType)
		}
	})

	t.Run("GetLayout: AddIntField(\"A\") したテーブルの HasField(\"A\") は true である", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		hasField := layout.Schema().HasField("A")
		if !hasField {
			t.Fatalf("フィールドの型が %v であるべきだが %v だった", true, hasField)
		}
	})

	t.Run("GetLayout: AddIntField(\"A\") と AddStringField(\"B\", 9) の Fields は [\"A\", \"B\"] である", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		schema.AddStringField("B", 9)
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		fields := layout.Schema().Fields()
		expected := []string{"A", "B"}
		if !slices.Equal(fields, expected) {
			t.Fatalf("Fieldsは %v であるべきだが %v だった", expected, fields)
		}
	})

	t.Run("GetLayout: AddStringField(\"B\", 9) の Length(\"B\") は 9 である", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddStringField("B", 9)
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		const expected int32 = 9
		length := layout.Schema().Length("B")
		if length != expected {
			t.Fatalf("Lengthは %d であるべきだが %d だった", expected, length)
		}
	})

	t.Run("GetLayout: SlotSize は作成時の Layout.SlotSize と一致する", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		schema.AddStringField("B", 9)
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		expected := record.NewLayOut(schema).SlotSize()
		slotSize := layout.SlotSize()
		if slotSize != expected {
			t.Fatalf("SlotSizeは %d であるべきだが %d だった", expected, slotSize)
		}
	})

	t.Run("GetLayout: Offset(\"A\") と Offset(\"B\") は作成時の Layout.Offset と一致する", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		schema.AddStringField("B", 9)
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		expected := record.NewLayOut(schema)
		offsetA := layout.Offset("A")
		if offsetA != expected.Offset("A") {
			t.Fatalf("AのOffsetは %d であるべきだが %d だった", expected.Offset("A"), offsetA)
		}
		offsetB := layout.Offset("B")
		if offsetB != expected.Offset("B") {
			t.Fatalf("BのOffsetは %d であるべきだが %d だった", expected.Offset("B"), offsetB)
		}
	})

	t.Run("GetLayout: smallint、bool、date の FldType は作成時の FieldType と一致する", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddSmallIntField("A")
		schema.AddBoolField("B")
		schema.AddDateField("C")
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}

		layout, err := tableMgr.GetLayout(ctx, tblname, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		fldTypeA := layout.Schema().FldType("A")
		if fldTypeA != record.SmallInt {
			t.Fatalf("Aの型が %d であるべきだが %d だった", record.SmallInt, fldTypeA)
		}
		fldTypeB := layout.Schema().FldType("B")
		if fldTypeB != record.Boolean {
			t.Fatalf("Bの型が %d であるべきだが %d だった", record.Boolean, fldTypeB)
		}
		fldTypeC := layout.Schema().FldType("C")
		if fldTypeC != record.Timestamp {
			t.Fatalf("Cの型が %d であるべきだが %d だった", record.Timestamp, fldTypeC)
		}
	})

	t.Run("GetLayout: Commit 後の別トランザクションでも Schema、Offset、SlotSize が一致する", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		schema := record.NewSchema()
		schema.AddIntField("A")
		schema.AddStringField("B", 9)

		tx1 := env.newTx(t)
		tableMgr, err := NewTableMgr(ctx, true, tx1)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx1); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("Commitに失敗した: %v", err)
		}

		tx2 := env.newTx(t)
		tableMgr, err = NewTableMgr(ctx, false, tx2)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		layout, err := tableMgr.GetLayout(ctx, tblname, tx2)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}

		expected := record.NewLayOut(schema)
		fields := layout.Schema().Fields()
		if !slices.Equal(fields, schema.Fields()) {
			t.Fatalf("Fieldsは %v であるべきだが %v だった", schema.Fields(), fields)
		}
		for _, fldname := range schema.Fields() {
			fldType := layout.Schema().FldType(fldname)
			if fldType != schema.FldType(fldname) {
				t.Fatalf("FldType(%q)は %d であるべきだが %d だった", fldname, schema.FldType(fldname), fldType)
			}
			length := layout.Schema().Length(fldname)
			if length != schema.Length(fldname) {
				t.Fatalf("Length(%q)は %d であるべきだが %d だった", fldname, schema.Length(fldname), length)
			}
			offset := layout.Offset(fldname)
			if offset != expected.Offset(fldname) {
				t.Fatalf("Offset(%q)は %d であるべきだが %d だった", fldname, expected.Offset(fldname), offset)
			}
		}
		slotSize := layout.SlotSize()
		if slotSize != expected.SlotSize() {
			t.Fatalf("SlotSizeは %d であるべきだが %d だった", expected.SlotSize(), slotSize)
		}
	})

	t.Run("CreateTable: テーブル名が上限ちょうどの長さなら成功する", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		if err := tableMgr.CreateTable(ctx, strings.Repeat("a", maxName), schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}
	})

	t.Run("CreateTable: テーブル名が上限を超えるとエラーになる", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField("A")
		if err := tableMgr.CreateTable(ctx, strings.Repeat("a", maxName+1), schema, tx); err == nil {
			t.Fatalf("CreateTableはエラーを返すべき")
		}
	})

	t.Run("CreateTable: フィールド名が上限ちょうどの長さなら成功する", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField(strings.Repeat("a", maxName))
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err != nil {
			t.Fatalf("CreateTableに失敗した: %v", err)
		}
	})

	t.Run("CreateTable: フィールド名が上限を超えるとエラーになる", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		schema := record.NewSchema()
		schema.AddIntField(strings.Repeat("a", maxName+1))
		if err := tableMgr.CreateTable(ctx, tblname, schema, tx); err == nil {
			t.Fatalf("CreateTableはエラーを返すべき")
		}
	})

	t.Run("NewTableMgr: isNew が true なら tblcat と fldcat 自身のフィールドを GetLayout で読める", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)
		tx := env.newTx(t)

		const isNew = true
		tableMgr, err := NewTableMgr(ctx, isNew, tx)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		tblLayout, err := tableMgr.GetLayout(ctx, tblTableName, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		tblFields := tblLayout.Schema().Fields()
		tblExpected := []string{tblColumnName, tblSlotSizeColumnName}
		if !slices.Equal(tblFields, tblExpected) {
			t.Fatalf("Fieldsは %v であるべきだが %v だった", tblExpected, tblFields)
		}

		fldLayout, err := tableMgr.GetLayout(ctx, fldTableName, tx)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		fldFields := fldLayout.Schema().Fields()
		fldExpected := []string{tblColumnName, tblFieldColumnName, tblTypeColumnName, tblLenColumnName, tblOffsetColumnName}
		if !slices.Equal(fldFields, fldExpected) {
			t.Fatalf("Fieldsは %v であるべきだが %v だった", fldExpected, fldFields)
		}
	})

	t.Run("NewTableMgr: 既存のカタログがあるとき isNew が false なら tblcat と fldcat は二重に登録されない", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		env := newTsTestEnv(t)

		tx1 := env.newTx(t)
		_, err := NewTableMgr(ctx, true, tx1)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("Commitに失敗した: %v", err)
		}

		tx2 := env.newTx(t)
		tableMgr, err := NewTableMgr(ctx, false, tx2)
		if err != nil {
			t.Fatalf("NewTableMgrに失敗した: %v", err)
		}
		tblLayout, err := tableMgr.GetLayout(ctx, tblTableName, tx2)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		tblFields := tblLayout.Schema().Fields()
		tblExpected := []string{tblColumnName, tblSlotSizeColumnName}
		if !slices.Equal(tblFields, tblExpected) {
			t.Fatalf("Fieldsは %v であるべきだが %v だった", tblExpected, tblFields)
		}

		fldLayout, err := tableMgr.GetLayout(ctx, fldTableName, tx2)
		if err != nil {
			t.Fatalf("GetLayoutに失敗した: %v", err)
		}
		fldFields := fldLayout.Schema().Fields()
		fldExpected := []string{tblColumnName, tblFieldColumnName, tblTypeColumnName, tblLenColumnName, tblOffsetColumnName}
		if !slices.Equal(fldFields, fldExpected) {
			t.Fatalf("Fieldsは %v であるべきだが %v だった", fldExpected, fldFields)
		}
	})
}
