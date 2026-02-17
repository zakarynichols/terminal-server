package session

import (
	"context"
	"sync"
	"sync/atomic"

	"cloudmux/hub"
	"cloudmux/ptycore"

	"github.com/creack/pty"
)

type Session struct {
	ptyMgr      *ptycore.Manager
	hub         *hub.Hub
	clientCount int32

	ctx    context.Context
	cancel context.CancelFunc
}

func New() *Session {
	ctx, cancel := context.WithCancel(context.Background())
	return &Session{
		ctx:    ctx,
		cancel: cancel,
	}
}

func (s *Session) Start() error {
	s.ptyMgr = ptycore.NewManager()
	if err := s.ptyMgr.Start(); err != nil {
		return err
	}

	s.hub = hub.New()
	go s.hub.Run()
	go s.forwardPTYOutput()
	go s.forwardPTYInput()

	return nil
}

func (s *Session) forwardPTYOutput() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case data := <-s.ptyMgr.OutputChan():
			s.hub.Broadcast(data)
		}
	}
}

func (s *Session) forwardPTYInput() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case data := <-s.hub.Input():
			s.ptyMgr.InputChan() <- data
		}
	}
}

func (s *Session) Hub() *hub.Hub {
	return s.hub
}

func (s *Session) PTY() *ptycore.Manager {
	return s.ptyMgr
}

func (s *Session) AddClient() {
	atomic.AddInt32(&s.clientCount, 1)
}

func (s *Session) RemoveClient() {
	atomic.AddInt32(&s.clientCount, -1)
}

func (s *Session) ClientCount() int {
	return int(atomic.LoadInt32(&s.clientCount))
}

func (s *Session) Resize(cols, rows uint16) {
	size := &pty.Winsize{
		Cols: cols,
		Rows: rows,
	}
	s.ptyMgr.ResizeChan() <- size
}

func (s *Session) Close() error {
	s.cancel()
	if s.ptyMgr != nil {
		return s.ptyMgr.Close()
	}
	return nil
}

func (s *Session) Shutdown(ctx context.Context) error {
	s.cancel()
	if s.ptyMgr != nil {
		return s.ptyMgr.Shutdown(ctx)
	}
	return nil
}

var defaultSession *Session
var once sync.Once

func Default() *Session {
	once.Do(func() {
		defaultSession = New()
		if err := defaultSession.Start(); err != nil {
			defaultSession = nil
		}
	})
	return defaultSession
}

func GetDefault() *Session {
	return defaultSession
}
