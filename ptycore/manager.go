package ptycore

import (
	"context"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"

	"github.com/creack/pty"
)

type Manager struct {
	ptmx     *os.File
	cmd      *exec.Cmd
	waitDone chan struct{}

	outputChan chan []byte
	inputChan  chan []byte
	resizeChan chan *pty.Winsize

	mu sync.Mutex
}

func NewManager() *Manager {
	return &Manager{
		outputChan: make(chan []byte, 256),
		inputChan:  make(chan []byte, 256),
		resizeChan: make(chan *pty.Winsize, 16),
		waitDone:   make(chan struct{}),
	}
}

func (m *Manager) Start() error {
	shell := os.Getenv("SHELL")
	if shell == "" {
		shell = "/bin/bash"
	}

	cmd := exec.Command(shell)
	cmd.Env = append(os.Environ(), "TERM=xterm-256color")

	ptmx, err := pty.Start(cmd)
	if err != nil {
		return err
	}

	m.ptmx = ptmx
	m.cmd = cmd

	go m.readLoop()
	go m.writeLoop()
	go m.waitLoop()

	return nil
}

func (m *Manager) readLoop() {
	buf := make([]byte, 4096)
	for {
		n, err := m.ptmx.Read(buf)
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}
		data := make([]byte, n)
		copy(data, buf[:n])
		select {
		case m.outputChan <- data:
		default:
		}
	}
}

func (m *Manager) writeLoop() {
	for {
		select {
		case data := <-m.inputChan:
			if _, err := m.ptmx.Write(data); err != nil {
				return
			}
		case size := <-m.resizeChan:
			if err := pty.Setsize(m.ptmx, size); err != nil {
			}
		}
	}
}

func (m *Manager) waitLoop() {
	m.cmd.Wait()
	close(m.waitDone)
}

func (m *Manager) OutputChan() <-chan []byte {
	return m.outputChan
}

func (m *Manager) InputChan() chan<- []byte {
	return m.inputChan
}

func (m *Manager) ResizeChan() chan<- *pty.Winsize {
	return m.resizeChan
}

func (m *Manager) WaitDone() <-chan struct{} {
	return m.waitDone
}

func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.ptmx != nil {
		m.ptmx.Close()
	}
	return nil
}

func (m *Manager) Shutdown(ctx context.Context) error {
	if m.cmd != nil && m.cmd.Process != nil {
		m.cmd.Process.Signal(syscall.SIGTERM)
	}

	select {
	case <-ctx.Done():
		if m.cmd != nil && m.cmd.Process != nil {
			m.cmd.Process.Kill()
		}
	case <-m.waitDone:
	}

	return m.Close()
}
