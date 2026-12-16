package ledger

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// Fast unit tests. They take no modeled time.

func newTestLedger(t *testing.T, accounts map[string]int64) *Ledger {
	t.Helper()
	l := New()
	for name, opening := range accounts {
		if err := l.Open(name, opening); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

func TestTransferMovesMoney(t *testing.T) {
	track(t)
	l := newTestLedger(t, map[string]int64{"alice": 1000, "bob": 0})
	if err := l.Transfer("alice", "bob", 250, "rent"); err != nil {
		t.Fatal(err)
	}
	a, _ := l.Balance("alice")
	b, _ := l.Balance("bob")
	if a != 750 || b != 250 {
		t.Fatalf("balances after transfer: alice=%d bob=%d, want 750 and 250", a, b)
	}
	if got := len(l.Entries()); got != 1 {
		t.Fatalf("entries = %d, want 1", got)
	}
}

func TestTransferRefusesOverdraft(t *testing.T) {
	track(t)
	l := newTestLedger(t, map[string]int64{"alice": 100, "bob": 0})
	err := l.Transfer("alice", "bob", 101, "too much")
	if !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("err = %v, want ErrInsufficientFunds", err)
	}
	if a, _ := l.Balance("alice"); a != 100 {
		t.Fatalf("alice = %d after a refused transfer, want 100", a)
	}
}

func TestTransferRejectsBadInput(t *testing.T) {
	track(t)
	l := newTestLedger(t, map[string]int64{"alice": 100})
	cases := []struct {
		from, to string
		amount   int64
		want     error
	}{
		{"alice", "nobody", 10, ErrUnknownAccount},
		{"nobody", "alice", 10, ErrUnknownAccount},
	}
	for _, c := range cases {
		if err := l.Transfer(c.from, c.to, c.amount, ""); !errors.Is(err, c.want) {
			t.Errorf("Transfer(%s, %s, %d) = %v, want %v", c.from, c.to, c.amount, err, c.want)
		}
	}
	if err := l.Transfer("alice", "alice", 0, ""); err == nil {
		t.Error("zero transfer accepted")
	}
	if err := l.Open("alice", 5); err == nil {
		t.Error("opened alice twice")
	}
	if err := l.Open("carol", -5); err == nil {
		t.Error("negative opening balance accepted")
	}
}

func TestTotalIsConserved(t *testing.T) {
	track(t)
	l := newTestLedger(t, map[string]int64{"a": 500, "b": 500, "c": 500})
	before := l.Total()
	for i := 0; i < 50; i++ {
		from, to := []string{"a", "b", "c"}[i%3], []string{"b", "c", "a"}[i%3]
		_ = l.Transfer(from, to, int64(i%7+1), "shuffle")
	}
	if after := l.Total(); after != before {
		t.Fatalf("total changed from %d to %d", before, after)
	}
}

func TestReplayExplainsBalances(t *testing.T) {
	track(t)
	opening := map[string]int64{"a": 300, "b": 0}
	l := newTestLedger(t, opening)
	_ = l.Transfer("a", "b", 120, "x")
	_ = l.Transfer("b", "a", 20, "y")
	r, err := Replay(opening, l.Entries())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range l.Accounts() {
		want, _ := l.Balance(name)
		got, _ := r.Balance(name)
		if got != want {
			t.Errorf("replayed %s = %d, want %d", name, got, want)
		}
	}
}

func TestSettleConfirmsEveryEntry(t *testing.T) {
	track(t)
	l := newTestLedger(t, map[string]int64{"a": 100, "b": 100})
	_ = l.Transfer("a", "b", 30, "")
	_ = l.Transfer("b", "a", 5, "")
	select {
	case c := <-l.SettleAsync():
		if c.Entries != 2 || c.Total != 35 {
			t.Fatalf("confirmation = %+v, want 2 entries and 35 moved", c)
		}
	case <-time.After(time.Second):
		t.Fatal("no confirmation")
	}
}

func ExampleLedger_Transfer() {
	l := New()
	_ = l.Open("alice", 1000)
	_ = l.Open("bob", 0)
	_ = l.Transfer("alice", "bob", 250, "rent")
	b, _ := l.Balance("bob")
	fmt.Println(b)
	// Output: 250
}
