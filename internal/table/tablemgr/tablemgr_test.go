package tablemgr

import (
	"context"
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
		tableMgr := NewTableMgr(ctx, isNew, tx)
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
}
