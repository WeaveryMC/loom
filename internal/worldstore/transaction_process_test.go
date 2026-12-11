package worldstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

func TestJournalProcessCrashBeforeCommit(t *testing.T) {
	const childDirectory = "LOOM_TEST_JOURNAL_CRASH_DIRECTORY"
	ctx := context.Background()
	chunk := Chunk{Region: region.ID{World: "minecraft:overworld", X: -1}, X: -1}
	first := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("committed")}
	pending := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{2},
		PreviousSequence: 1, Payload: []byte("pending")}
	if path := os.Getenv(childDirectory); path != "" {
		store, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		_, err = store.Append(ctx, pending, func() error {
			fmt.Println("transaction-entered")
			select {
			case <-time.After(30 * time.Second):
				return errors.New("parent did not kill the waiting transaction")
			}
		})
		t.Fatalf("pending write was not interrupted: %v", err)
	}

	path := t.TempDir()
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	permit := func() error { return nil }
	firstReceipt, appendErr := store.Append(ctx, first, permit)
	if err := errors.Join(appendErr, store.Close()); err != nil {
		t.Fatal(err)
	}

	deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	child := exec.CommandContext(deadline, os.Args[0], "-test.run=^TestJournalProcessCrashBeforeCommit$")
	child.Env = append(os.Environ(), childDirectory+"="+path)
	child.Stderr = os.Stderr
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	line := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Scan()
		line <- scanner.Text()
	}()
	select {
	case marker := <-line:
		if marker != "transaction-entered" {
			cancel()
			_ = child.Wait()
			t.Fatalf("child did not reach the pending transaction: %q", marker)
		}
	case <-deadline.Done():
		_ = child.Wait()
		t.Fatal(deadline.Err())
	}
	killErr := child.Process.Kill()
	var crashed *exec.ExitError
	waitErr := child.Wait()
	if killErr != nil || !errors.As(waitErr, &crashed) || crashed.ProcessState.Success() {
		t.Fatalf("expected an interrupted writer: kill=%v wait=%v", killErr, waitErr)
	}

	store, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	entry, err := store.Latest(ctx, chunk, permit)
	if err != nil || entry.Receipt != firstReceipt || string(entry.Write.Payload) != string(first.Payload) {
		t.Fatalf("interrupted write changed the committed version: %+v, %v", entry, err)
	}
	receipt, err := store.Append(ctx, pending, permit)
	if err != nil || receipt.Sequence != firstReceipt.Sequence+1 {
		t.Fatalf("pending request was not cleanly retryable: %+v, %v", receipt, err)
	}
}
