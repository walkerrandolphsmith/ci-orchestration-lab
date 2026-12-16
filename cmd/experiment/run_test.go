package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The helper process copies the way gh runs an extension: the parent starts a
// child that shares its output and exits on SIGINT without passing the signal
// on. The child cleans up only when it gets SIGINT itself.
func TestMain(m *testing.M) {
	switch os.Getenv("LAB_HELPER") {
	case "parent":
		child := exec.Command(os.Args[0])
		child.Env = append(os.Environ(), "LAB_HELPER=child")
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			os.Exit(2)
		}
		time.Sleep(time.Hour) // SIGINT ends the parent with the default action
	case "child":
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, os.Interrupt)
		fmt.Println("child ready")
		select {
		case <-ch:
			fmt.Println("child cleaned up")
			os.Exit(0)
		case <-time.After(time.Minute): // never outlive a failed test for long
			os.Exit(3)
		}
	}
	os.Exit(m.Run())
}

// syncBuffer is a bytes.Buffer that is safe to write and read from different
// goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestStopReachesGrandchildAndReturns(t *testing.T) {
	var out syncBuffer
	pr, pw := io.Pipe()
	go io.Copy(io.Discard, pr)

	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), "LAB_HELPER=parent")
	// A writer that is not an *os.File makes exec copy through a pipe. A
	// leftover child that holds the pipe would block Wait without WaitDelay.
	cmd.Stdout = io.MultiWriter(&out, pw)
	cmd.Stderr = cmd.Stdout
	p, err := launch("helper", filepath.Join(t.TempDir(), "helper.log"), cmd, func() { pw.Close() })
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(out.String(), "child ready") {
		if time.Now().After(deadline) {
			t.Fatalf("child did not start: %q", out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	stopped := make(chan struct{})
	go func() { p.stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Fatal("stop did not return")
	}
	if !strings.Contains(out.String(), "child cleaned up") {
		t.Fatalf("child did not get SIGINT: %q", out.String())
	}
	if err := syscall.Kill(-cmd.Process.Pid, 0); err == nil {
		t.Fatal("process group still has members after stop")
	}
}

func TestStopAfterExitReturns(t *testing.T) {
	cmd := exec.Command("true")
	p, err := launch("true", "", cmd, func() {})
	if err != nil {
		t.Fatal(err)
	}
	<-p.done
	done := make(chan struct{})
	go func() { p.stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stop on an exited process did not return")
	}
	var nilProc *proc
	nilProc.stop()
}
