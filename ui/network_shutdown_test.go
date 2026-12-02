package ui

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

func TestNetworkQuitDrainsScheduledFrame(t *testing.T) {
	for _, exit := range []*tcell.EventKey{
		tcell.NewEventKey(tcell.KeyRune, 'q', tcell.ModNone),
		tcell.NewEventKey(tcell.KeyRune, 'Q', tcell.ModNone),
		tcell.NewEventKey(tcell.KeyCtrlC, 0, tcell.ModCtrl),
	} {
		t.Run(exit.Name(), func(t *testing.T) {
			screen := tcell.NewSimulationScreen("UTF-8")
			app := tview.NewApplication().SetScreen(screen).SetRoot(tview.NewBox(), true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := &DashboardV2{app: app, pages: tview.NewPages(), ctx: ctx, cancel: cancel,
				runDone: make(chan struct{}), ready: make(chan struct{}),
				overviewNetwork: newBoxedTextView("Network")}
			d.scheduler = newFrameScheduler(app, 60, 5*time.Second, nil)
			d.activePage.Store("overview")
			d.networkFrameFn = d.renderOverviewNetwork

			ready := sync.OnceFunc(func() { close(d.ready) })
			app.SetBeforeDrawFunc(func(tcell.Screen) bool {
				ready()
				return false
			})
			d.installKeybindings()
			keyHandled := make(chan struct{})
			capture := app.GetInputCapture()
			app.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
				if event.Rune() == 'x' {
					close(keyHandled)
					return nil
				}
				return capture(event)
			})
			queued := make(chan struct{})
			release := make(chan struct{})
			allowFrame := sync.OnceFunc(func() { close(release) })
			defer allowFrame()
			queueDraw := d.scheduler.queueDraw
			frameRan := make(chan struct{})
			frames := 0
			d.scheduler.queueDraw = func(fn func()) {
				frames++
				if frames == 2 {
					close(queued)
					<-release
				}
				queueDraw(fn)
				if frames == 2 {
					close(frameRan)
				}
			}
			d.scheduler.Start()
			go func() {
				defer close(d.runDone)
				_ = app.Run()
			}()
			awaitNetworkSignal(t, d.ready, "terminal ready")
			d.UpdateNetworkStatus(func() (NetworkStatus, bool) { return NetworkStatus{}, false })
			awaitNetworkSignal(t, queued, "queued Network retry")
			if err := screen.PostEvent(exit); err != nil {
				t.Fatal(err)
			}
			awaitNetworkSignal(t, ctx.Done(), "quit cancellation")
			externalStop := make(chan struct{})
			go func() {
				d.Stop()
				close(externalStop)
			}()
			if err := screen.PostEvent(tcell.NewEventKey(tcell.KeyRune, 'x', tcell.ModNone)); err != nil {
				t.Fatal(err)
			}
			// The acknowledgment cannot arrive until the event loop handles the
			// update. A quit handler waiting for the scheduler strands both.
			awaitNetworkSignal(t, keyHandled, "responsive event loop during quit drain")
			allowFrame()
			awaitNetworkSignal(t, frameRan, "Network frame acknowledgment")
			awaitNetworkSignal(t, externalStop, "concurrent runtime stop")
			awaitNetworkSignal(t, d.scheduler.done, "frame scheduler exit")
			awaitNetworkSignal(t, d.runDone, "terminal exit")
		})
	}
}

func awaitNetworkSignal(t *testing.T, signal <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}
