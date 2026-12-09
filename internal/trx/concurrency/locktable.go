package concurrency

import (
	"context"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/keingoon/simpledb/internal/file"
)

const (
	maxtime  = 10000
	shardNum = 128
	// W=bit31, U=bit30, Readers=bits[0..29]
	wLockedMask     = int32(^(1<<31 - 1))
	upgradeMask     = int32(1 << 30)
	readerCountMask = int32((1 << 30) - 1)
	maxSpinCount    = 30
)

type LockMode int8

const (
	readMode LockMode = iota
	writeMode
)

type waiter struct {
	ch         chan struct{}
	mode       LockMode
	upgrade    bool
	upgraded   bool
	prev, next *waiter
}

func newWaiter(mode LockMode, upgrade bool, upgraded bool) *waiter {
	return &waiter{ch: make(chan struct{}), mode: mode, upgrade: upgrade, upgraded: upgraded, prev: nil, next: nil}
}

// blockLock は1ブロックのロック状態。シャードはこれを探すためだけに使う。
type blockLock struct {
	state       int32 // first 1bit is write/read flag, second 1bit is upgrade flag, last 31bits are reader count
	rHead       *waiter
	rTail       *waiter
	wHead       *waiter
	wTail       *waiter
	upgradeHead *waiter
	upgradeTail *waiter
	mu          sync.Mutex
}

type lockShard struct {
	locks map[file.BlockId]*blockLock
	mu    sync.Mutex
}

func newLockShard() *lockShard {
	return &lockShard{locks: make(map[file.BlockId]*blockLock)}
}

func (lk *blockLock) enqueueRead(w *waiter) {
	if lk.rTail == nil {
		lk.rHead = w
		lk.rTail = w
	} else {
		w.prev = lk.rTail
		lk.rTail.next = w
		lk.rTail = w
	}
}

func (lk *blockLock) enqueueWrite(w *waiter) {
	if lk.wTail == nil {
		lk.wHead = w
		lk.wTail = w
	} else {
		w.prev = lk.wTail
		lk.wTail.next = w
		lk.wTail = w
	}
}

func (lk *blockLock) enqueueUpgrade(w *waiter) {
	if lk.upgradeTail == nil {
		lk.upgradeHead = w
		lk.upgradeTail = w
	} else {
		w.prev = lk.upgradeTail
		lk.upgradeTail.next = w
		lk.upgradeTail = w
	}
}

func (lk *blockLock) enqueueUpgradeFront(w *waiter) {
	w.prev, w.next = nil, nil
	if lk.upgradeHead == nil {
		lk.upgradeHead = w
		lk.upgradeTail = w
		return
	}
	w.next = lk.upgradeHead
	lk.upgradeHead.prev = w
	lk.upgradeHead = w
}

func (lk *blockLock) dequeueRead(w *waiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		lk.rHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		lk.rTail = w.prev
	}
	w.prev, w.next = nil, nil
}

func (lk *blockLock) dequeueWrite(w *waiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		lk.wHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		lk.wTail = w.prev
	}
	w.prev, w.next = nil, nil
}

func (lk *blockLock) dequeueUpgrade(w *waiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		lk.upgradeHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		lk.upgradeTail = w.prev
	}
	w.prev, w.next = nil, nil
}

func (lk *blockLock) wakeAllReadWaiters() []*waiter {
	rWaiters := make([]*waiter, 0)
	for rw := lk.rHead; rw != nil; {
		next := rw.next
		close(rw.ch)
		lk.dequeueRead(rw)
		rWaiters = append(rWaiters, rw)
		rw = next
	}
	return rWaiters
}

func (lk *blockLock) wakeWriteWaiter() *waiter {
	writeWaiter := lk.wHead
	if writeWaiter == nil {
		return nil
	}
	close(writeWaiter.ch)
	lk.dequeueWrite(writeWaiter)
	return writeWaiter
}

func (lk *blockLock) wakeUpgradeWaiter() *waiter {
	upgradeWaiter := lk.upgradeHead
	if upgradeWaiter == nil {
		return nil
	}
	close(upgradeWaiter.ch)
	lk.dequeueUpgrade(upgradeWaiter)
	return upgradeWaiter
}

type LockTable struct {
	shards       []*lockShard
	shardNum     int32
	maxtime      int32
	maxSpinCount int32
}

func NewLockTable() *LockTable {
	shards := make([]*lockShard, shardNum)
	for i := 0; i < shardNum; i++ {
		shards[i] = newLockShard()
	}
	return &LockTable{shards, shardNum, maxtime, maxSpinCount}
}

func (locktbl *LockTable) getShard(blk *file.BlockId) *lockShard {
	h := fnvHash(blk.ToString())
	shardIndex := int32(h % uint32(locktbl.shardNum))
	return locktbl.shards[shardIndex]
}

func fnvHash(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

// get はブロックのロックを返す。無ければ作る。使い終わってもマップからは外さない。
func (locktbl *LockTable) get(blk *file.BlockId) *blockLock {
	shard := locktbl.getShard(blk)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	lk := shard.locks[*blk]
	if lk == nil {
		lk = &blockLock{}
		shard.locks[*blk] = lk
	}
	return lk
}

func (locktbl *LockTable) SLock(ctx context.Context, blk *file.BlockId, rwaiter *waiter) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(locktbl.maxtime)*time.Millisecond)
	defer cancel()

	lk := locktbl.get(blk)

	for {
		// fast path
		for i := 0; i < int(locktbl.maxSpinCount); i++ {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			old := atomic.LoadInt32(&lk.state)
			// block SLock when W lock is held or an upgrade is reserved
			if (old&wLockedMask) != 0 || (old&upgradeMask) != 0 {
				continue
			}
			new := old + 1
			if atomic.CompareAndSwapInt32(&lk.state, old, new) {
				return nil
			}
		}

		// slow path
		if err := locktbl.slowSLock(ctx, lk, rwaiter); err != nil {
			return err
		}
	}
}

func (locktbl *LockTable) slowSLock(ctx context.Context, lk *blockLock, rwaiter *waiter) error {
	lk.mu.Lock()
	lk.enqueueRead(rwaiter)
	lk.mu.Unlock()
	select {
	case <-ctx.Done():
		lk.mu.Lock()
		lk.dequeueRead(rwaiter)
		lk.mu.Unlock()
		return ctx.Err()
	case <-rwaiter.ch:
		return nil
	}
}

func (locktbl *LockTable) XLock(ctx context.Context, blk *file.BlockId, wwaiter *waiter) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(locktbl.maxtime)*time.Millisecond)
	defer cancel()

	lk := locktbl.get(blk)

	for {
		// fast path
		for i := 0; i < int(locktbl.maxSpinCount); i++ {
			select {
			case <-ctx.Done():
				// upgrade待ちがある場合は、CASでupgradeビットをクリアする
				if wwaiter.upgrade && wwaiter.upgraded {
					for {
						cur := atomic.LoadInt32(&lk.state)
						if (cur & upgradeMask) == 0 {
							break
						}
						next := cur &^ upgradeMask
						if atomic.CompareAndSwapInt32(&lk.state, cur, next) {
							break
						}
					}
					wwaiter.upgraded = false
				}
				return ctx.Err()
			default:
			}
			old := atomic.LoadInt32(&lk.state)
			locked := old & wLockedMask
			upgrade := old & upgradeMask
			readers := old & readerCountMask

			// upgradeの場合
			if wwaiter.upgrade && !wwaiter.upgraded {
				if upgrade != 0 {
					continue
				}
				new := old | upgradeMask
				if !atomic.CompareAndSwapInt32(&lk.state, old, new) {
					continue
				}
				wwaiter.upgraded = true
			}

			if locked != 0 {
				continue
			}

			new := old | wLockedMask
			if wwaiter.upgrade {
				if readers != 1 {
					continue
				}
				if wwaiter.upgraded {
					new -= 1
					new &= ^upgradeMask
				}
			} else {
				if readers > 0 {
					continue
				}
			}
			if atomic.CompareAndSwapInt32(&lk.state, old, new) {
				return nil
			}
		}

		// slow path
		if err := locktbl.slowXLock(ctx, lk, wwaiter); err != nil {
			return err
		}
	}
}

func (locktbl *LockTable) slowXLock(ctx context.Context, lk *blockLock, wwaiter *waiter) error {
	lk.mu.Lock()
	if wwaiter.upgrade {
		if wwaiter.upgraded {
			// 予約済みアップグレードはupgrade列の先頭に配置
			lk.enqueueUpgradeFront(wwaiter)
		} else {
			// 予約未取得は通常のupgrade列末尾へ
			lk.enqueueUpgrade(wwaiter)
		}
	} else {
		// 通常のwrite待機
		lk.enqueueWrite(wwaiter)
	}
	lk.mu.Unlock()

	select {
	case <-ctx.Done():
		lk.mu.Lock()
		if wwaiter.upgrade {
			lk.dequeueUpgrade(wwaiter)
		} else {
			lk.dequeueWrite(wwaiter)
		}
		// upgrade待ちがある場合は、CASでupgradeビットをクリアする
		if wwaiter.upgrade && wwaiter.upgraded {
			for {
				cur := atomic.LoadInt32(&lk.state)
				if (cur & upgradeMask) == 0 {
					break
				}
				next := cur &^ upgradeMask
				if atomic.CompareAndSwapInt32(&lk.state, cur, next) {
					break
				}
			}
			wwaiter.upgraded = false
		}
		lk.mu.Unlock()
		return ctx.Err()
	case <-wwaiter.ch:
		return nil
	}
}

func (locktbl *LockTable) Unlock(ctx context.Context, blk *file.BlockId, owner *waiter) error {
	lk := locktbl.get(blk)

	old := atomic.LoadInt32(&lk.state)
	prevLocked := old & wLockedMask

	var updated int32
	if prevLocked != 0 {
		new := (old &^ wLockedMask)
		// write中は他がstateを変更しない前提のため、in-place更新
		atomic.StoreInt32(&lk.state, new)
		updated = new
	} else {
		// readしてる時はread数だけatomic減算の戻り値を利用
		updated = atomic.AddInt32(&lk.state, -1)
	}

	lk.mu.Lock()
	// 譲渡ポリシー:
	// - writeビットが落ちているときのみ誰かを起こす
	// - readers==1 かつ upgrade待機がある場合は upgrade を優先的に付与
	// - readers==0 の場合は write → read の順
	// - readers>=1 の場合は read を起こす（スループット重視）
	if updated&wLockedMask == 0 {
		// Safety: 自分の予約（owner.upgraded）だけをクリア
		if owner != nil && owner.upgrade && owner.upgraded {
			for {
				cur := atomic.LoadInt32(&lk.state)
				if (cur & upgradeMask) == 0 {
					break
				}
				next := cur &^ upgradeMask
				if atomic.CompareAndSwapInt32(&lk.state, cur, next) {
					break
				}
			}
			owner.upgraded = false
		}
		// 最優先: 直前が単一読者で upgrade 待ちがいる
		readers := updated & readerCountMask
		if readers == 0 {
			if ww := lk.wakeWriteWaiter(); ww == nil {
				lk.wakeAllReadWaiters()
			}
		} else if readers == 1 && lk.upgradeHead != nil {
			lk.wakeUpgradeWaiter()
		} else {
			lk.wakeAllReadWaiters()
		}
	}
	lk.mu.Unlock()

	return nil
}
