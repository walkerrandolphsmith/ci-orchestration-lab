package ledger

import (
	"fmt"
	"testing"
	"time"
)

// Slow tests. Each one does a small amount of real work and then calls
// modeledSleep for the time the same work takes in a real suite (a database
// to load, statements to render, a long audit to replay). Together with the
// modeled setup in TestMain they make one pipeline run take about 8 modeled
// minutes before any change is verified.

func bigLedger(t *testing.T, accounts, transfers int) (*Ledger, map[string]int64) {
	t.Helper()
	opening := map[string]int64{}
	l := New()
	for i := 0; i < accounts; i++ {
		name := fmt.Sprintf("acct-%04d", i)
		opening[name] = 10_000
		if err := l.Open(name, 10_000); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < transfers; i++ {
		from := fmt.Sprintf("acct-%04d", (i*7)%accounts)
		to := fmt.Sprintf("acct-%04d", (i*13+1)%accounts)
		if from == to {
			continue
		}
		_ = l.Transfer(from, to, int64(i%50+1), "month-end")
	}
	return l, opening
}

func TestArtificiallySlowMonthEndReconcile(t *testing.T) {
	track(t)
	l, opening := bigLedger(t, 200, 5_000)
	var want int64
	for _, v := range opening {
		want += v
	}
	if got := l.Total(); got != want {
		t.Fatalf("month-end total = %d, want %d", got, want)
	}
	modeledSleep(3 * time.Minute)
}

func TestArtificiallySlowAuditReplay(t *testing.T) {
	track(t)
	l, opening := bigLedger(t, 100, 3_000)
	r, err := Replay(opening, l.Entries())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range l.Accounts() {
		a, _ := l.Balance(name)
		b, _ := r.Balance(name)
		if a != b {
			t.Fatalf("audit replay of %s = %d, want %d", name, b, a)
		}
	}
	modeledSleep(2 * time.Minute)
}

func TestArtificiallySlowStatementExport(t *testing.T) {
	track(t)
	l, _ := bigLedger(t, 50, 1_000)
	lines := 0
	for _, e := range l.Entries() {
		if s := fmt.Sprintf("%d,%s,%s,%d,%s", e.Seq, e.From, e.To, e.Amount, e.Memo); s == "" {
			t.Fatal("empty statement line")
		}
		lines++
	}
	if lines != len(l.Entries()) {
		t.Fatalf("exported %d lines, want %d", lines, len(l.Entries()))
	}
	modeledSleep(1 * time.Minute)
}
