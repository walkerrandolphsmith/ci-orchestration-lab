// Package ledger is the subject under orchestration: a small double-entry
// ledger with an asynchronous settlement worker. The code is real and so
// are its tests. Some tests stand in for slow work and one has the timing
// shape of a real flaky test. See the README of this repository.
package ledger

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ErrInsufficientFunds is returned when a transfer would overdraw an account.
var ErrInsufficientFunds = errors.New("insufficient funds")

// ErrUnknownAccount is returned for an account that was never opened.
var ErrUnknownAccount = errors.New("unknown account")

// Entry is one posted transfer.
type Entry struct {
	Seq    int
	From   string
	To     string
	Amount int64
	Memo   string
}

// Ledger holds balances in minor units (cents) and the entries that moved them.
type Ledger struct {
	mu       sync.Mutex
	balances map[string]int64
	entries  []Entry

	// Latency returns how long the settlement worker takes to confirm a
	// batch. It is a field so a test can model a slow or busy worker.
	Latency func() time.Duration
}

// New returns an empty ledger.
func New() *Ledger {
	return &Ledger{balances: map[string]int64{}, Latency: func() time.Duration { return 0 }}
}

// Open creates an account with an opening balance.
func (l *Ledger) Open(account string, opening int64) error {
	if opening < 0 {
		return fmt.Errorf("open %s: negative opening balance %d", account, opening)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.balances[account]; ok {
		return fmt.Errorf("open %s: account exists", account)
	}
	l.balances[account] = opening
	return nil
}

// Transfer moves amount from one account to another.
func (l *Ledger) Transfer(from, to string, amount int64, memo string) error {
	if amount <= 0 {
		return fmt.Errorf("transfer %s->%s: amount must be positive, got %d", from, to, amount)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	fb, ok := l.balances[from]
	if !ok {
		return fmt.Errorf("transfer from %s: %w", from, ErrUnknownAccount)
	}
	if _, ok := l.balances[to]; !ok {
		return fmt.Errorf("transfer to %s: %w", to, ErrUnknownAccount)
	}
	if fb < amount {
		return fmt.Errorf("transfer %s->%s of %d: %w", from, to, amount, ErrInsufficientFunds)
	}
	l.balances[from] = fb - amount
	l.balances[to] += amount
	l.entries = append(l.entries, Entry{Seq: len(l.entries) + 1, From: from, To: to, Amount: amount, Memo: memo})
	return nil
}

// Balance returns the balance of an account.
func (l *Ledger) Balance(account string) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.balances[account]
	if !ok {
		return 0, fmt.Errorf("balance of %s: %w", account, ErrUnknownAccount)
	}
	return b, nil
}

// Total returns the sum of all balances. Transfers never change it.
func (l *Ledger) Total() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var t int64
	for _, b := range l.balances {
		t += b
	}
	return t
}

// Entries returns a copy of the posted entries in order.
func (l *Ledger) Entries() []Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Entry(nil), l.entries...)
}

// Accounts returns the account names in sorted order.
func (l *Ledger) Accounts() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	names := make([]string, 0, len(l.balances))
	for n := range l.balances {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Replay builds a new ledger from opening balances and a list of entries.
// It is how an audit checks that the entries explain the balances.
func Replay(opening map[string]int64, entries []Entry) (*Ledger, error) {
	r := New()
	names := make([]string, 0, len(opening))
	for n := range opening {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if err := r.Open(n, opening[n]); err != nil {
			return nil, err
		}
	}
	for _, e := range entries {
		if err := r.Transfer(e.From, e.To, e.Amount, e.Memo); err != nil {
			return nil, fmt.Errorf("replay entry %d: %w", e.Seq, err)
		}
	}
	return r, nil
}

// Confirmation is what the settlement worker sends when a batch is settled.
type Confirmation struct {
	Entries int
	Total   int64
}

// SettleAsync hands the current entries to the settlement worker and returns
// a channel that receives the confirmation once the worker is done. The
// worker takes as long as Latency says.
func (l *Ledger) SettleAsync() <-chan Confirmation {
	l.mu.Lock()
	n := len(l.entries)
	var moved int64
	for _, e := range l.entries {
		moved += e.Amount
	}
	latency := l.Latency
	l.mu.Unlock()

	ch := make(chan Confirmation, 1)
	go func() {
		time.Sleep(latency())
		ch <- Confirmation{Entries: n, Total: moved}
	}()
	return ch
}
