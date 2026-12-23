package w8lab

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// managedProcess is one real OS child process (authority or a lab node).
type managedProcess struct {
	name     string
	kind     string
	addr     string
	dir      string
	cmd      *exec.Cmd
	log      *os.File
	client   *LoopbackClient
	mu       sync.Mutex
	alive    bool
	pid      int
	waitDone chan struct{}
}

func reserveLoopbackAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func (b *Bridge) spawnProcess(kind, name, binary, addr, dir string, extra ...string) (*managedProcess, error) {
	if _, err := os.Stat(binary); err != nil {
		return nil, fmt.Errorf("%s binary %s unavailable: %w", kind, binary, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	logPath := filepath.Join(dir, "process.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	args := append([]string{"--listen", addr, "--dir", dir}, extra...)
	cmd := exec.Command(binary, args...)
	cmd.Stderr = logFile
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start %s: %w", kind, err)
	}
	p := &managedProcess{name: name, kind: kind, addr: addr, dir: dir, cmd: cmd, log: logFile, pid: cmd.Process.Pid, waitDone: make(chan struct{})}
	ready := make(chan string, 1)
	readErr := make(chan error, 1)
	go func() {
		r := bufio.NewReader(stdout)
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				readErr <- err
				return
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "READY ") {
				ready <- strings.TrimSpace(strings.TrimPrefix(line, "READY "))
				break
			}
		}
		for {
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
		}
	}()
	select {
	case url := <-ready:
		if url == "" {
			url = "http://" + addr
		}
		p.client = NewLoopbackClient(url, 10*time.Second)
		p.alive = true
	case err := <-readErr:
		_ = cmd.Wait()
		_ = logFile.Close()
		return nil, fmt.Errorf("%s exited before READY: %w", kind, err)
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
		return nil, fmt.Errorf("%s READY timeout", kind)
	}
	go func() {
		_ = cmd.Wait()
		p.mu.Lock()
		p.alive = false
		p.mu.Unlock()
		_ = logFile.Close()
		close(p.waitDone)
	}()
	return p, nil
}

func (p *managedProcess) Alive() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.alive
}
func (p *managedProcess) PID() int {
	if p == nil {
		return 0
	}
	return p.pid
}

// Kill terminates the real OS child with SIGKILL (lab process fault injection).
func (p *managedProcess) Kill() error {
	if p == nil {
		return errors.New("process not started")
	}
	p.mu.Lock()
	alive := p.alive
	p.mu.Unlock()
	if !alive {
		return nil
	}
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-p.waitDone:
	case <-time.After(5 * time.Second):
	}
	return nil
}

func (p *managedProcess) Terminate() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	alive := p.alive
	p.mu.Unlock()
	if !alive {
		return nil
	}
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		_ = p.cmd.Process.Kill()
	}
	select {
	case <-p.waitDone:
	case <-time.After(3 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.waitDone
	}
	return nil
}

func (b *Bridge) processManifest() map[string]any {
	out := map[string]any{"run_id": b.opts.RunID, "lab_root": b.opts.LabRoot, "crash_model": b.opts.CrashModel, "processes": []any{}}
	ps := []any{}
	if b.authority != nil {
		ps = append(ps, map[string]any{"name": "authority", "kind": "authority", "pid": b.authority.PID(), "addr": b.authority.addr, "alive": b.authority.Alive(), "dir": b.authority.dir})
	}
	for _, name := range []string{"node-A", "node-B"} {
		if p := b.nodes[name]; p != nil {
			ps = append(ps, map[string]any{"name": name, "kind": "node", "pid": p.PID(), "addr": p.addr, "alive": p.Alive(), "dir": p.dir})
		}
	}
	if b.bridgePID > 0 {
		ps = append(ps, map[string]any{"name": "bridge", "kind": "bridge", "pid": b.bridgePID, "alive": true, "dir": b.opts.LabRoot})
	}
	out["processes"] = ps
	return out
}

func (b *Bridge) writeProcessManifest() error {
	data, err := jsonMarshalIndent(b.processManifest())
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(b.runDir, "processes.json"), data, 0o600)
}

func contextWithTimeout(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, 15*time.Second)
}
