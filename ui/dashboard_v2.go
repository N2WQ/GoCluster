package ui

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dxcluster/config"
	"dxcluster/internal/asynclog"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

const (
	accentTag   = "[#7aa2f7]"
	accentReset = "[-]"
)

const (
	placeholderHeader    = "[lightgray]Cluster[-]: --  [lightgray]Version[-]: --  [lightgray]Uptime[-]: --:--"
	placeholderMem       = "[lightgray]Heap[-]: --  [lightgray]Sys[-]: --  [lightgray]Goroutines[-]: --"
	placeholderEventsMem = "[lightgray]Heap[-]: --  [lightgray]Sys[-]: --  [lightgray]GC p99 (interval)[-]: --  [lightgray]Last GC[-]: --  [lightgray]Goroutines[-]: --"
	placeholderIngest    = "[lightgray]RBN[-]: -- | [lightgray]CW[-] -- | [lightgray]RTTY[-] -- | [lightgray]FT8[-] -- | [lightgray]FT4[-] -- | [lightgray]FT2[-] --\n" +
		"[lightgray]PSK[-]: -- | [lightgray]CW[-] -- | [lightgray]RTTY[-] -- | [lightgray]FT8[-] -- | [lightgray]FT4[-] -- | [lightgray]FT2[-] -- | [lightgray]MSK[-] -- | [lightgray]PSK[-] --\n" +
		"[lightgray]P92[-]: --\n"
	placeholderPathSummary = "[lightgray]Path[-]: -- updates / -- stale"
	placeholderPathDetail  = "[lightgray]Path[-]: -- (U) / -- (S) / -- (N) / -- (G) / -- (H) / -- (B) / -- (M) / -- (T)"
	placeholderPipeline    = "[lightgray]Primary Dedupe[-]: -- | [lightgray]Secondary[-]: F-- M-- S--\n" +
		"[lightgray]Corrections[-]: -- | [lightgray]Unlicensed[-]: -- | [lightgray]Harmonics[-]: -- | [lightgray]Reputation[-]: --\n" +
		"\n" +
		"Stabilizer: average turns per call (entered → ended)\n" +
		"Entered ↓ / Ended →       ?     S     P     V     C     B\n" +
		"?                        —     —     —     —     —     —\n" +
		"S                        —     —     —     —     —     —\n" +
		"P                        —     —     —     —     —     —"
	placeholderPipelineCounters = "\nStabilizer: age drops=--\n" +
		"Stabilizer: retained letter=--\n" +
		"Corrected output: no grid=--"
	placeholderCaches = "[lightgray]Grid cache[-]:  [[white:white]   [black:white]326,629[-:-]   [-:-]░░░░] 98.5%  |  [lightgray]Meta[-]: [[white:white]  [black:white] 5,479[-:-]  [-:-]] 99.5%\n" +
		"\n" +
		"[lightgray]Custom SCP[-]: -- (R) / -- (S)\n" +
		"[lightgray]160m[-]: --  [lightgray]80m[-]: --  [lightgray]40m[-]: --  [lightgray]20m[-]: --\n" +
		"\n" +
		"[lightgray]CTY[-]: --  [lightgray]FCC[-]: --  [lightgray]Skew[-]: --"
	placeholderPath               = "[lightgray]Prop prior cache[-]: -- / --\n[lightgray]H3 path pairs[-]: -- (L2) / -- (L1)\n[lightgray]160m[-]: -- / --   [lightgray]80m[-]: -- / --"
	placeholderIngestSources      = "[lightgray]Ingest[-]: -- / 4 connected\n\n(none)"
	placeholderNetwork            = "[lightgray]Waiting for connection status[-]"
	placeholderValidation         = "CTY drop: --"
	placeholderUnlicensed         = "Unlicensed drop: --"
	placeholderCorrected          = "Call decisions: --"
	placeholderHarmonics          = "Harmonics: --"
	placeholderEvents             = "No events yet."
	streamPanelMaxLines           = 200
	overviewPipelineDefaultHeight = 11
	pipelineDetailHeight          = 14
	overviewPipelineMinHeight     = 4
	overviewCachesDefaultHeight   = 9
	overviewCachesMinHeight       = 3
	overviewPathMinHeight         = 3
	overviewSourcesDefaultHeight  = 5
	overviewSourcesMinHeight      = 3
	overviewSourcesMaxHeight      = 10
)

var (
	uiBorderColor      = tcell.ColorGray
	uiTitleColor       = tcell.NewRGBColor(170, 180, 200)
	uiFocusBorderColor = tcell.NewRGBColor(122, 162, 247)
	uiFocusTitleColor  = tcell.NewRGBColor(122, 162, 247)
)

// DashboardV2 implements the page-based tview UI.
type DashboardV2 struct {
	app        *tview.Application
	pages      *tview.Pages
	scheduler  *frameScheduler
	activePage atomic.Value

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	ready chan struct{}
	// runDone closes only when the application goroutine has actually returned.
	// Stop may time out waiting for the scheduler, so its return alone is not a
	// witness that a dashboard generation can safely be replaced.
	runDone      chan struct{}
	stopOnce     sync.Once
	stopComplete chan struct{}

	snapshot      atomic.Pointer[dashboardSnapshot]
	statsMu       sync.Mutex
	statsLines    []string
	networkMu     sync.RWMutex
	networkReader NetworkStatusReader

	// The app event loop owns the last complete Network sample and its layout.
	networkStatus      NetworkStatus
	networkReady       bool
	networkWidth       int
	networkDrawnWidth  int
	networkDiagnostics bool

	overviewRoot      *tview.Flex
	overviewHdr       *tview.TextView
	overviewMem       *tview.TextView
	overviewIngest    *tview.TextView
	overviewPipeline  *tview.TextView
	overviewCaches    *tview.TextView
	overviewPath      *tview.TextView
	overviewSources   *tview.TextView
	overviewNetwork   *tview.TextView
	ingestRoot        *tview.Flex
	ingestHdr         *tview.TextView
	ingestIngest      *tview.TextView
	ingestValidation  *streamPanel
	ingestUnlicensed  *streamPanel
	pipelineRoot      *tview.Flex
	pipelineHdr       *tview.TextView
	pipelineQuality   *tview.TextView
	pipelineCorrected *streamPanel
	pipelineHarmonics *streamPanel
	eventsRoot        *tview.Flex
	eventsHdr         *tview.TextView
	eventsMem         *tview.TextView
	eventsIngest      *tview.TextView
	eventsPipeline    *tview.TextView
	eventsStream      *streamPanel

	overviewGroup focusGroup
	ingestGroup   focusGroup
	pipelineGroup focusGroup
	eventsGroup   focusGroup

	pageOrder []string
	pageIndex int
	helpShown bool
	metrics   *Metrics

	pagePresent map[string]bool

	snapshotFrameFn   func()
	validationFrameFn func()
	unlicensedFrameFn func()
	correctedFrameFn  func()
	harmonicsFrameFn  func()
	eventsFrameFn     func()
	networkFrameFn    func()

	overviewPipelineHeight int
	overviewCachesHeight   int
	overviewPathHeight     int
	overviewSourcesHeight  int
}

const (
	ingestRatesTitle      = "Ingest Rates (per min)"
	ingestRatesPaneHeight = 6
)

// NewDashboardV2 constructs the v2 dashboard if enabled.
func NewDashboardV2(cfg config.UIConfig, enable bool) *DashboardV2 {
	return newDashboardV2(cfg, enable, nil)
}

// An injected screen is used by build-tagged integration tests. Production
// keeps tview's normal terminal selection by passing nil.
func newDashboardV2(cfg config.UIConfig, enable bool, screen tcell.Screen) *DashboardV2 {
	if !enable {
		return nil
	}

	// Stop calls the retained cancel function; the returned dashboard owns that lifecycle.
	ctx, cancel := context.WithCancel(context.Background())
	app := tview.NewApplication().EnableMouse(cfg.V2.EnableMouse)
	if screen != nil {
		app.SetScreen(screen)
	}
	pages := tview.NewPages()
	ready := make(chan struct{})
	var once sync.Once

	metrics := NewMetrics()
	d := &DashboardV2{
		app:                    app,
		pages:                  pages,
		ctx:                    ctx,
		cancel:                 cancel,
		ready:                  ready,
		runDone:                make(chan struct{}),
		pageOrder:              cfg.V2.Pages,
		metrics:                metrics,
		pagePresent:            make(map[string]bool),
		overviewPipelineHeight: overviewPipelineDefaultHeight,
		overviewCachesHeight:   overviewCachesDefaultHeight,
		overviewPathHeight:     overviewPathMinHeight,
		overviewSourcesHeight:  overviewSourcesDefaultHeight,
	}

	eventBufferOpts := streamPanelOptionsFromConfig(cfg.V2.EventBuffer, streamPanelMaxLines)
	debugBufferOpts := streamPanelOptionsFromConfig(cfg.V2.DebugBuffer, streamPanelMaxLines)

	d.overviewHdr = newBoxedTextView("Overview").SetScrollable(false)
	d.overviewMem = newBoxedTextView("Memory")
	d.overviewIngest = newBoxedTextView("Ingest Rates (per min)")
	d.overviewPipeline = newBoxedTextView("Pipeline Quality")
	d.overviewCaches = newBoxedTextView("Caches & Data Freshness")
	d.overviewPath = newBoxedTextView("Path Predictions")
	d.overviewSources = newBoxedTextView("Ingest Sources")
	d.overviewSources.SetScrollable(true)
	d.overviewNetwork = newBoxedTextView("Network")
	d.overviewNetwork.SetScrollable(true).SetWrap(true).SetWordWrap(true)
	d.seedOverviewPlaceholders()
	d.overviewRoot = tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(d.overviewHdr, 3, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.overviewMem, 3, 0, false).
		AddItem(newSpacer(), 1, 0, false)
	addOverviewTopSections(d.overviewRoot, d.overviewIngest)
	d.overviewRoot.
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.overviewPipeline, overviewPipelineDefaultHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.overviewCaches, overviewCachesDefaultHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.overviewPath, overviewPathMinHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.overviewSources, overviewSourcesDefaultHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.overviewNetwork, 0, 1, false)
	d.ingestHdr = newBoxedTextView("Overview").SetScrollable(false)
	d.ingestIngest = newBoxedTextView(ingestRatesTitle)
	d.ingestValidation = newStreamPanelWithOptions("Validation", eventBufferOpts, true)
	d.ingestUnlicensed = newStreamPanelWithOptions("Unlicensed", eventBufferOpts, true)
	d.seedIngestPlaceholders()
	d.ingestRoot = tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(d.ingestHdr, 3, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.ingestIngest, ingestRatesPaneHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.ingestValidation.Primitive(), 28, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.ingestUnlicensed.Primitive(), 28, 0, false)

	d.pipelineHdr = newBoxedTextView("Overview").SetScrollable(false)
	d.pipelineQuality = newBoxedTextView("Pipeline Quality")
	d.pipelineCorrected = newStreamPanelWithOptions("Call decisions", eventBufferOpts, true)
	d.pipelineHarmonics = newStreamPanelWithOptions("Harmonics", eventBufferOpts, true)
	d.seedPipelinePlaceholders()
	d.pipelineRoot = tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(d.pipelineHdr, 3, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.pipelineQuality, pipelineDetailHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.pipelineCorrected.Primitive(), 28, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.pipelineHarmonics.Primitive(), 28, 0, false)

	d.eventsHdr = newBoxedTextView("Overview").SetScrollable(false)
	d.eventsMem = newBoxedTextView("Memory / GC")
	d.eventsIngest = newBoxedTextView("Ingest Rates (per min)")
	d.eventsPipeline = newBoxedTextView("Pipeline Quality")
	d.eventsStream = newStreamPanelWithOptions("Events", debugBufferOpts, false)
	d.seedEventsPlaceholders()
	d.eventsRoot = tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(d.eventsHdr, 3, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.eventsMem, 3, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.eventsIngest, 6, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.eventsPipeline, overviewPipelineDefaultHeight, 0, false).
		AddItem(newSpacer(), 1, 0, false).
		AddItem(d.eventsStream.Primitive(), 0, 1, false)

	d.overviewGroup = newFocusGroup(
		newFocusBox(d.overviewSources, "Ingest Sources", true),
		newFocusBox(d.overviewNetwork, "Network", true),
	)
	d.ingestGroup = newFocusGroup(d.ingestValidation, d.ingestUnlicensed)
	d.pipelineGroup = newFocusGroup(d.pipelineCorrected, d.pipelineHarmonics)
	d.eventsGroup = newFocusGroup(d.eventsStream)

	d.addPage("overview", d.overviewRoot)
	d.addPage("ingest", d.ingestRoot)
	d.addPage("pipeline", d.pipelineRoot)
	d.addPage("events", d.eventsRoot)

	help := buildHelpOverlay()
	d.addPage("help", help)

	d.snapshotFrameFn = d.renderSnapshot
	d.validationFrameFn = func() { d.ingestValidation.Render(d.app) }
	d.unlicensedFrameFn = func() { d.ingestUnlicensed.Render(d.app) }
	d.correctedFrameFn = func() { d.pipelineCorrected.Render(d.app) }
	d.harmonicsFrameFn = func() { d.pipelineHarmonics.Render(d.app) }
	d.eventsFrameFn = func() { d.eventsStream.Render(d.app) }
	d.networkFrameFn = d.renderOverviewNetwork

	d.scheduler = newFrameScheduler(app, cfg.V2.TargetFPS, 100*time.Millisecond, metrics.ObserveRender)
	d.scheduler.Start()

	app.SetBeforeDrawFunc(func(screen tcell.Screen) bool {
		// tview holds its application lock here. Only invalidate the layout.
		width, _ := screen.Size()
		if width != d.networkWidth {
			d.networkWidth = width
			d.scheduleNetworkRefresh()
		}
		once.Do(func() { close(ready) })
		return false
	})
	d.installKeybindings()
	d.installRoot()

	go func() {
		defer close(d.runDone)
		if err := app.Run(); err != nil {
			log.Printf("UI: tview-v2 error: %v", err)
		}
	}()

	return d
}

func streamPanelOptionsFromConfig(buf config.UIV2BufferConfig, fallbackMaxEvents int) streamPanelOptions {
	maxEvents := buf.MaxEvents
	if maxEvents <= 0 {
		maxEvents = fallbackMaxEvents
	}
	if maxEvents <= 0 {
		maxEvents = 1
	}
	maxBytes := 0
	if buf.MaxBytesMB > 0 {
		maxBytes = buf.MaxBytesMB * 1024 * 1024
	}
	return streamPanelOptions{
		MaxEvents:        maxEvents,
		MaxBytes:         maxBytes,
		MaxMessageBytes:  buf.MaxMessageBytes,
		EvictOnByteLimit: buf.EvictOnByteLimit,
	}
}

func (d *DashboardV2) installRoot() {
	root := tview.NewFlex().SetDirection(tview.FlexRow).
		AddItem(d.pages, 0, 1, true).
		AddItem(buildFooter(), 1, 0, false)
	d.app.SetRoot(root, true)
	d.showFirstAvailablePage()
}

func (d *DashboardV2) installKeybindings() {
	d.app.SetInputCapture(func(event *tcell.EventKey) *tcell.EventKey {
		if d.helpShown {
			if event.Key() == tcell.KeyEsc || event.Rune() == 'H' || event.Rune() == 'h' || event.Rune() == '?' {
				d.toggleHelp(false)
				return nil
			}
		}

		if pageName, _ := d.pages.GetFrontPage(); pageName == "ingest" {
			if d.ingestGroup.handleScroll(d.app, event) {
				return nil
			}
		} else if pageName == "overview" {
			if d.overviewGroup.handleScroll(d.app, event) {
				return nil
			}
		} else if pageName == "pipeline" {
			if d.pipelineGroup.handleScroll(d.app, event) {
				return nil
			}
		} else if pageName == "events" {
			if d.eventsGroup.handleScroll(d.app, event) {
				return nil
			}
		}

		switch event.Key() {
		case tcell.KeyTab:
			if pageName, _ := d.pages.GetFrontPage(); pageName == "ingest" {
				d.ingestGroup.cycle(d.app, 1)
			} else if pageName == "overview" {
				d.overviewGroup.cycle(d.app, 1)
			} else if pageName == "pipeline" {
				d.pipelineGroup.cycle(d.app, 1)
			} else if pageName == "events" {
				d.eventsGroup.cycle(d.app, 1)
			} else {
				d.nextPage()
			}
			return nil
		case tcell.KeyBacktab:
			if pageName, _ := d.pages.GetFrontPage(); pageName == "ingest" {
				d.ingestGroup.cycle(d.app, -1)
			} else if pageName == "overview" {
				d.overviewGroup.cycle(d.app, -1)
			} else if pageName == "pipeline" {
				d.pipelineGroup.cycle(d.app, -1)
			} else if pageName == "events" {
				d.eventsGroup.cycle(d.app, -1)
			} else {
				d.prevPage()
			}
			return nil
		case tcell.KeyCtrlC:
			d.requestStop()
			return nil
		}

		switch event.Rune() {
		case 'q', 'Q':
			d.requestStop()
			return nil
		case 'H', 'h', '?':
			d.toggleHelp(!d.helpShown)
			return nil
		case 'o', 'O':
			d.showPage("overview")
			return nil
		case 'i', 'I':
			d.showPage("ingest")
			return nil
		case 'p', 'P':
			d.showPage("pipeline")
			return nil
		case 'e', 'E':
			d.showPage("events")
			return nil
		case 'd', 'D':
			if !d.helpShown && d.currentActivePage() == "overview" && d.overviewNetwork != nil {
				d.toggleNetworkDiagnostics()
				return nil
			}
		}

		return event
	})
}

func (d *DashboardV2) toggleHelp(show bool) {
	d.helpShown = show
	d.pages.ShowPage("help")
	d.pages.SendToFront("help")
	if !show {
		d.pages.HidePage("help")
	}
}

func (d *DashboardV2) showPage(name string) {
	if !d.pageEnabled(name) || !d.pageAvailable(name) {
		return
	}
	for i, page := range d.pageOrder {
		if page == name {
			d.pageIndex = i
			break
		}
	}
	d.pages.SwitchToPage(name)
	d.activePage.Store(name)
	d.refreshVisiblePage(name)
	if d.metrics != nil {
		d.metrics.PageSwitch()
	}
	switch name {
	case "overview":
		d.overviewGroup.set(d.app, 0)
	case "ingest":
		d.ingestGroup.set(d.app, 0)
	case "pipeline":
		d.pipelineGroup.set(d.app, 0)
	case "events":
		d.eventsGroup.set(d.app, 0)
	}
}

func (d *DashboardV2) showFirstAvailablePage() {
	if d == nil {
		return
	}
	if name, ok := d.firstAvailablePage(); ok {
		d.showPage(name)
	}
}

func (d *DashboardV2) firstAvailablePage() (string, bool) {
	if d == nil {
		return "", false
	}
	for _, name := range d.pageOrder {
		if d.pageAvailable(name) {
			return name, true
		}
	}
	return "", false
}

func (d *DashboardV2) nextPage() {
	if len(d.pageOrder) == 0 {
		return
	}
	d.cyclePage(1)
}

func (d *DashboardV2) prevPage() {
	if len(d.pageOrder) == 0 {
		return
	}
	d.cyclePage(-1)
}

func (d *DashboardV2) pageEnabled(name string) bool {
	for _, page := range d.pageOrder {
		if page == name {
			return true
		}
	}
	return false
}

func (d *DashboardV2) pageAvailable(name string) bool {
	if d == nil {
		return false
	}
	return d.pagePresent[name]
}

func (d *DashboardV2) addPage(name string, page tview.Primitive) {
	if d == nil || d.pages == nil || page == nil || name == "" {
		return
	}
	d.pages.AddPage(name, page, true, false)
	d.pagePresent[name] = true
}

func (d *DashboardV2) cyclePage(delta int) {
	if d == nil || len(d.pageOrder) == 0 {
		return
	}
	for i := 0; i < len(d.pageOrder); i++ {
		d.pageIndex += delta
		if d.pageIndex < 0 {
			d.pageIndex = len(d.pageOrder) - 1
		} else if d.pageIndex >= len(d.pageOrder) {
			d.pageIndex = 0
		}
		name := d.pageOrder[d.pageIndex]
		if d.pageAvailable(name) {
			d.showPage(name)
			return
		}
	}
}

func (d *DashboardV2) WaitReady() {
	_ = d.WaitReadyStatus()
}

// WaitReadyStatus distinguishes a first draw from an application that exited
// before drawing. The caller owns any deadline and retains the dashboard if
// terminal work has not actually returned.
func (d *DashboardV2) WaitReadyStatus() bool {
	if d == nil || d.ready == nil {
		return false
	}
	if d.runDone == nil {
		<-d.ready
		return true
	}
	select {
	case <-d.runDone:
		return false
	default:
	}
	select {
	case <-d.ready:
		select {
		case <-d.runDone:
			return false
		default:
			return true
		}
	case <-d.runDone:
		return false
	}
}

// WaitStopped witnesses the scheduler, application, and dashboard-owned
// goroutines, not just the time-bounded return from Stop. It may block; the
// lifecycle owner must retain the dashboard until it returns.
func (d *DashboardV2) WaitStopped() {
	if d == nil {
		return
	}
	if d.scheduler != nil {
		<-d.scheduler.done
	}
	if d.runDone != nil {
		<-d.runDone
	}
	d.wg.Wait()
}

func (d *DashboardV2) Stop() {
	if d == nil {
		return
	}
	d.requestStop()
	<-d.stopComplete
}

// requestStop leaves the event loop available to acknowledge a frame already
// queued by the scheduler. Keyboard and runtime shutdown share one drain.
func (d *DashboardV2) requestStop() {
	d.stopOnce.Do(func() {
		d.cancel()
		d.stopComplete = make(chan struct{})
		go d.finishStop()
	})
}

func (d *DashboardV2) finishStop() {
	defer close(d.stopComplete)
	if d.scheduler != nil {
		d.scheduler.Stop()
	}
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		log.Printf("UI: dashboard stop timeout, some goroutines may leak")
	}
	if d.app != nil {
		d.app.Stop()
	}
}

func (d *DashboardV2) SetStats(lines []string) {
	if d == nil || d.scheduler == nil {
		return
	}
	d.statsMu.Lock()
	d.statsLines = appendFilteredOverviewLines(d.statsLines[:0], lines)
	d.statsMu.Unlock()
	d.scheduler.Schedule("snapshot", d.snapshotFrameFn)
}

func (d *DashboardV2) SetSnapshot(snapshot Snapshot) {
	if d == nil || d.scheduler == nil {
		return
	}
	d.snapshot.Store(cloneSnapshot(snapshot))
	d.scheduler.Schedule("snapshot", d.snapshotFrameFn)
}

func (d *DashboardV2) renderSnapshot() {
	active := d.currentActivePage()
	if active == "" {
		d.refreshVisiblePage("overview")
		d.refreshVisiblePage("ingest")
		d.refreshVisiblePage("pipeline")
		d.refreshVisiblePage("events")
		return
	}
	d.refreshVisiblePage(active)
}

type dashboardSnapshot struct {
	GeneratedAt     time.Time
	HasContent      bool
	Header          string
	HeaderIP        string
	Memory          string
	EventsMemory    string
	Ingest          string
	IngestDetail    string
	IngestRBNStatus string
	Pipeline        string
	PipelineDetail  string
	Caches          string
	Path            string
	Sources         string
	PipelineHeight  int
	CachesHeight    int
	PathHeight      int
	SourcesHeight   int
}

func cloneSnapshot(src Snapshot) *dashboardSnapshot {
	snap := buildDashboardSnapshot(src.GeneratedAt, src.OverviewLines)
	if snap.HasContent {
		snap.HeaderIP = "--"
		if src.ExternalIPv4.Is4() {
			snap.HeaderIP = src.ExternalIPv4.String()
		}
		snap.EventsMemory = src.EventsMemoryLine
		snap.IngestDetail = strings.Join(src.IngestLines, "\n")
		snap.IngestRBNStatus = src.IngestRBNStatus
		snap.PipelineDetail = strings.Join(src.PipelineLines, "\n")
	}
	return snap
}

func buildDashboardSnapshot(generatedAt time.Time, lines []string) *dashboardSnapshot {
	snap := &dashboardSnapshot{
		GeneratedAt: generatedAt,
		HasContent:  len(lines) > 0,
	}
	if len(lines) == 0 {
		return snap
	}
	snap.Header = lines[0]
	// The legacy stats fallback has CTY data at index 2, not a memory row.
	if len(lines) > 2 && lines[1] == "MEMORY / GC" {
		snap.Memory = lines[2]
	}
	snap.Ingest = joinOverviewSection(lines, "INGEST RATES (per min)", "PIPELINE QUALITY")
	snap.Pipeline, snap.PipelineHeight = joinOverviewSectionWithHeight(lines, "PIPELINE QUALITY", "CACHES & DATA FRESHNESS", overviewPipelineMinHeight)

	cacheIdx := -1
	pathIdx := -1
	sourceIdx := -1
	networkIdx := -1
	for i, line := range lines {
		switch line {
		case "CACHES & DATA FRESHNESS":
			cacheIdx = i
		case "PATH PREDICTIONS":
			pathIdx = i
		case "INGEST SOURCES":
			sourceIdx = i
		case "NETWORK":
			networkIdx = i
		}
	}
	if cacheIdx >= 0 && pathIdx > cacheIdx+1 {
		snap.Caches, snap.CachesHeight = joinLinesWithHeight(lines[cacheIdx+1:pathIdx], overviewCachesMinHeight)
	}
	pathEnd := networkIdx
	if sourceIdx > pathIdx+1 && sourceIdx < pathEnd {
		pathEnd = sourceIdx
	}
	if pathIdx >= 0 && pathEnd > pathIdx+1 {
		snap.Path, snap.PathHeight = joinLinesWithHeight(lines[pathIdx+1:pathEnd], overviewPathMinHeight)
	}
	if sourceIdx >= 0 && networkIdx > sourceIdx+1 {
		snap.Sources, snap.SourcesHeight = joinLinesWithHeight(lines[sourceIdx+1:networkIdx], overviewSourcesMinHeight)
		if snap.SourcesHeight > overviewSourcesMaxHeight {
			// Keep every source in the scrollable TextView while bounding the
			// visible pane so a large upstream set cannot consume the overview.
			snap.SourcesHeight = overviewSourcesMaxHeight
		}
	}
	return snap
}

func joinOverviewSection(lines []string, startMarker, endMarker string) string {
	section := overviewSectionLines(lines, startMarker, endMarker)
	if len(section) == 0 {
		return ""
	}
	return strings.Join(section, "\n")
}

func joinOverviewSectionWithHeight(lines []string, startMarker, endMarker string, minHeight int) (string, int) {
	return joinLinesWithHeight(overviewSectionLines(lines, startMarker, endMarker), minHeight)
}

func joinLinesWithHeight(lines []string, minHeight int) (string, int) {
	lines = appendFilteredOverviewLines(nil, lines)
	if len(lines) == 0 {
		return "", 0
	}
	height := len(lines) + 2
	if height < minHeight {
		height = minHeight
	}
	return strings.Join(lines, "\n"), height
}

func appendFilteredOverviewLines(dst []string, lines []string) []string {
	for _, line := range lines {
		if isRemovedOverviewPipelineLine(line) {
			continue
		}
		dst = append(dst, line)
	}
	return dst
}

func isRemovedOverviewPipelineLine(line string) bool {
	line = strings.TrimSpace(line)
	if strings.HasPrefix(line, "Stabilizer: average turns per call (entered → ended)") ||
		strings.HasPrefix(line, "Stabilizer: age drops=") ||
		strings.HasPrefix(line, "Stabilizer: retained letter=") {
		return false
	}
	for _, prefix := range []string{
		"[yellow]Resolver[-]:",
		"Resolver:",
		"[yellow]Resolver Pressure[-]:",
		"Resolver Pressure:",
		"[yellow]Stabilizer[-]:",
		"Stabilizer:",
		"[yellow]Temporal[-]:",
		"Temporal:",
		"[yellow]FT Burst[-]:",
		"FT Burst:",
	} {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}

func (d *DashboardV2) AppendDropped(line string) {
	if strings.HasPrefix(line, "CTY drop:") {
		d.appendStream(d.ingestValidation, "ingest", "validation", d.validationFrameFn, line)
	}
}

func (d *DashboardV2) AppendCall(line string) {
	d.appendStream(d.pipelineCorrected, "pipeline", "corrected", d.correctedFrameFn, line)
}

func (d *DashboardV2) AppendUnlicensed(line string) {
	d.appendStream(d.ingestUnlicensed, "ingest", "unlicensed", d.unlicensedFrameFn, line)
}

func (d *DashboardV2) AppendHarmonic(line string) {
	d.appendStream(d.pipelineHarmonics, "pipeline", "harmonics", d.harmonicsFrameFn, line)
}

func (d *DashboardV2) appendStream(panel *streamPanel, pageName, scheduleID string, frameFn func(), line string) {
	if d == nil || panel == nil || d.scheduler == nil {
		return
	}
	panel.Append(line)
	if d.currentActivePage() != pageName {
		return
	}
	// Coalesce updates per frame; the scheduler keeps only the latest per ID.
	d.scheduler.Schedule(scheduleID, frameFn)
}

func (d *DashboardV2) AppendReputation(line string) {
	if d == nil {
		return
	}
}

func (d *DashboardV2) AppendSystem(line string) {
	if d == nil {
		return
	}
	d.appendStream(d.eventsStream, "events", "events", d.eventsFrameFn, line)
}

func (d *DashboardV2) SystemWriter() io.Writer {
	if d == nil {
		return nil
	}
	return &dashboardV2LineWriter{append: d.AppendSystem}
}

// DashboardSystemDiscard describes a row lost by a bounded system writer.
type DashboardSystemDiscard uint8

const (
	DashboardSystemOversizedRow DashboardSystemDiscard = iota + 1
	DashboardSystemIncompleteRow
	DashboardSystemGapRowsUnknown
)

const dashboardV2MaxSystemRowBytes = asynclog.MaxMessageBytes

// DashboardV2BoundedSystemWriter stages at most one bounded, incomplete row.
// Its owner must serialize Write, MarkGap, and Close, including their callbacks.
// The owner must reserve its buffer and temporary row copies before construction
// and keep that backing charged until the writer and its callbacks have retired.
type DashboardV2BoundedSystemWriter struct {
	dashboard   *DashboardV2
	onDiscard   func(DashboardSystemDiscard)
	buf         []byte
	discard     DashboardSystemDiscard
	gapReported bool
	closed      bool
}

// NewBoundedSystemWriter creates a logger-owned writer after its caller has
// reserved maxRowBytes of staging and the accompanying writer/callback backing.
// The limit counts bytes before trailing carriage returns are removed.
func (d *DashboardV2) NewBoundedSystemWriter(maxRowBytes int, onDiscard func(DashboardSystemDiscard)) (*DashboardV2BoundedSystemWriter, error) {
	if d == nil || onDiscard == nil || maxRowBytes < 1 || maxRowBytes > dashboardV2MaxSystemRowBytes {
		return nil, fmt.Errorf("invalid bounded dashboard system writer configuration")
	}
	return &DashboardV2BoundedSystemWriter{
		dashboard: d,
		onDiscard: onDiscard,
		buf:       make([]byte, 0, maxRowBytes),
	}, nil
}

// Write borrows p only for the duration of the call. The callback and display
// delivery run synchronously without an internal lock held by the writer.
func (w *DashboardV2BoundedSystemWriter) Write(p []byte) (int, error) {
	if w == nil || w.closed {
		return 0, io.ErrClosedPipe
	}
	n := len(p)
	for len(p) > 0 {
		idx := bytes.IndexByte(p, '\n')
		if w.discard != 0 {
			if w.discard == DashboardSystemGapRowsUnknown && !w.gapReported {
				w.gapReported = true
				w.onDiscard(DashboardSystemGapRowsUnknown)
			}
			if idx < 0 {
				break
			}
			p = p[idx+1:]
			w.discard = 0
			w.gapReported = false
			continue
		}
		fragment := p
		if idx >= 0 {
			fragment = p[:idx]
		}
		if len(fragment) > cap(w.buf)-len(w.buf) {
			w.buf = w.buf[:0]
			w.discard = DashboardSystemOversizedRow
			w.onDiscard(DashboardSystemOversizedRow)
			if idx < 0 {
				break
			}
			p = p[idx+1:]
			w.discard = 0
			continue
		}
		w.buf = append(w.buf, fragment...)
		if idx < 0 {
			break
		}
		line := string(bytes.TrimRight(w.buf, "\r"))
		w.buf = w.buf[:0]
		w.dashboard.AppendSystem(line)
		p = p[idx+1:]
	}
	return n, nil
}

// MarkGap invalidates any incomplete row and resynchronizes after the next LF.
// Already displayed rows cannot be recalled. A caller must record the rejected
// input separately; the callback identifies only possible additional row loss.
func (w *DashboardV2BoundedSystemWriter) MarkGap() {
	if w == nil || w.closed {
		return
	}
	if len(w.buf) > 0 && !w.gapReported {
		w.gapReported = true
		w.onDiscard(DashboardSystemGapRowsUnknown)
	}
	w.buf = w.buf[:0]
	w.discard = DashboardSystemGapRowsUnknown
}

// Close drops one valid unfinished row and releases the writer's fixed buffer.
// Oversized or gap-discarded rows have already been accounted for separately.
func (w *DashboardV2BoundedSystemWriter) Close() error {
	if w == nil || w.closed {
		return nil
	}
	incomplete := w.discard == 0 && len(w.buf) != 0
	w.closed = true
	w.buf = nil
	w.dashboard = nil
	if incomplete {
		w.onDiscard(DashboardSystemIncompleteRow)
	}
	w.onDiscard = nil
	return nil
}

func newBoxedTextView(title string) *tview.TextView {
	tv := tview.NewTextView().SetDynamicColors(true).SetWrap(false)
	tv.SetBorder(true)
	applyFocusStyle(tv, title, false)
	return tv
}

func applyFocusStyle(tv *tview.TextView, title string, focused bool) {
	if tv == nil {
		return
	}
	applyFocusBoxStyle(tv.Box, title, focused)
}

func applyFocusBoxStyle(box *tview.Box, title string, focused bool) {
	if box == nil {
		return
	}
	if title != "" {
		box.SetTitle(title).SetTitleAlign(tview.AlignLeft)
	}
	if focused {
		box.SetBorderColor(uiFocusBorderColor)
		box.SetTitleColor(uiFocusTitleColor)
		return
	}
	box.SetBorderColor(uiBorderColor)
	box.SetTitleColor(uiTitleColor)
}

func newSpacer() *tview.Box {
	return tview.NewBox()
}

func buildFooter() *tview.TextView {
	return tview.NewTextView().SetDynamicColors(true).SetText(
		accentText("H") + "elp  " + accentText("O") + "verview  " + accentText("I") + "ngest  " + accentText("P") + "ipeline  " + accentText("E") + "vents  [Q]Quit",
	)
}

func (d *DashboardV2) updateOverviewBoxes(lines []string) {
	d.updateOverviewSnapshot(buildDashboardSnapshot(time.Time{}, lines))
}

func (d *DashboardV2) updateOverviewSnapshot(snap *dashboardSnapshot) {
	if snap == nil || !snap.HasContent {
		d.seedOverviewPlaceholders()
		return
	}
	setOverviewHeader(d.overviewHdr, snap.Header, snap.HeaderIP)
	if snap.Memory != "" {
		setBoxText(d.overviewMem, snap.Memory)
	}
	if snap.Ingest != "" {
		setBoxText(d.overviewIngest, snap.Ingest)
	}
	if snap.Pipeline != "" {
		setBoxText(d.overviewPipeline, snap.Pipeline)
		if d.overviewRoot != nil && snap.PipelineHeight > 0 && snap.PipelineHeight != d.overviewPipelineHeight {
			d.overviewRoot.ResizeItem(d.overviewPipeline, snap.PipelineHeight, 0)
			d.overviewPipelineHeight = snap.PipelineHeight
		}
	}
	if snap.Caches != "" {
		setBoxText(d.overviewCaches, snap.Caches)
		if d.overviewRoot != nil && snap.CachesHeight > 0 && snap.CachesHeight != d.overviewCachesHeight {
			d.overviewRoot.ResizeItem(d.overviewCaches, snap.CachesHeight, 0)
			d.overviewCachesHeight = snap.CachesHeight
		}
	}
	if snap.Path != "" {
		setBoxText(d.overviewPath, snap.Path)
		// Grow-only resize preserves full path bucket visibility while avoiding
		// repetitive layout churn on every stats refresh.
		if d.overviewRoot != nil && snap.PathHeight > d.overviewPathHeight {
			d.overviewRoot.ResizeItem(d.overviewPath, snap.PathHeight, 0)
			d.overviewPathHeight = snap.PathHeight
		}
	}
	if snap.Sources != "" {
		setBoxText(d.overviewSources, snap.Sources)
		if d.overviewRoot != nil && d.overviewSources != nil && snap.SourcesHeight > 0 && snap.SourcesHeight != d.overviewSourcesHeight {
			d.overviewRoot.ResizeItem(d.overviewSources, snap.SourcesHeight, 0)
			d.overviewSourcesHeight = snap.SourcesHeight
		}
	} else {
		setBoxText(d.overviewSources, placeholderIngestSources)
	}
}

func (d *DashboardV2) updateIngestSnapshot(snap *dashboardSnapshot) {
	if snap == nil || !snap.HasContent {
		d.seedIngestPlaceholders()
		return
	}
	setOverviewHeader(d.ingestHdr, snap.Header, snap.HeaderIP)
	if d.ingestIngest != nil {
		title := ingestRatesTitle
		if snap.IngestRBNStatus != "" {
			title += " | " + snap.IngestRBNStatus
		}
		d.ingestIngest.SetTitle(title)
	}
	if ingest := cmp.Or(snap.IngestDetail, snap.Ingest); ingest != "" {
		setBoxText(d.ingestIngest, ingest)
	}
}

func (d *DashboardV2) updatePipelineSnapshot(snap *dashboardSnapshot) {
	if snap == nil || !snap.HasContent {
		d.seedPipelinePlaceholders()
		return
	}
	setOverviewHeader(d.pipelineHdr, snap.Header, snap.HeaderIP)
	if pipeline := cmp.Or(snap.PipelineDetail, snap.Pipeline); pipeline != "" {
		setBoxText(d.pipelineQuality, pipeline)
	}
}

func (d *DashboardV2) updateEventsOverviewBoxes(lines []string) {
	d.updateEventsOverviewSnapshot(buildDashboardSnapshot(time.Time{}, lines))
}

func (d *DashboardV2) updateEventsOverviewSnapshot(snap *dashboardSnapshot) {
	if snap == nil || !snap.HasContent {
		d.seedEventsPlaceholders()
		return
	}
	setOverviewHeader(d.eventsHdr, snap.Header, snap.HeaderIP)
	if memory := cmp.Or(snap.EventsMemory, snap.Memory); memory != "" {
		setBoxText(d.eventsMem, memory)
	}
	if snap.Ingest != "" {
		setBoxText(d.eventsIngest, snap.Ingest)
	}
	if snap.Pipeline != "" {
		setBoxText(d.eventsPipeline, snap.Pipeline)
	}
}

func (d *DashboardV2) seedOverviewPlaceholders() {
	setOverviewHeader(d.overviewHdr, placeholderHeader, "--")
	setBoxText(d.overviewMem, placeholderMem)
	setBoxText(d.overviewIngest, placeholderIngest+placeholderPathSummary)
	setBoxText(d.overviewPipeline, placeholderPipeline)
	setBoxText(d.overviewCaches, placeholderCaches)
	setBoxText(d.overviewPath, placeholderPath)
	setBoxText(d.overviewSources, placeholderIngestSources)
	if !d.networkReady {
		setBoxText(d.overviewNetwork, placeholderNetwork)
	}
}

func (d *DashboardV2) seedEventsPlaceholders() {
	if d == nil {
		return
	}
	setOverviewHeader(d.eventsHdr, placeholderHeader, "--")
	setBoxText(d.eventsMem, placeholderEventsMem)
	setBoxText(d.eventsIngest, placeholderIngest+placeholderPathSummary)
	setBoxText(d.eventsPipeline, placeholderPipeline)
	d.eventsStream.SetText(placeholderEvents)
}

func (d *DashboardV2) seedIngestPlaceholders() {
	if d == nil || d.ingestHdr == nil || d.ingestIngest == nil {
		return
	}
	d.ingestIngest.SetTitle(ingestRatesTitle)
	setOverviewHeader(d.ingestHdr, placeholderHeader, "--")
	setBoxText(d.ingestIngest, placeholderIngest+placeholderPathDetail)
	d.ingestValidation.SetText(placeholderValidation)
	d.ingestUnlicensed.SetText(placeholderUnlicensed)
}

func (d *DashboardV2) seedPipelinePlaceholders() {
	if d == nil || d.pipelineHdr == nil || d.pipelineQuality == nil {
		return
	}
	setOverviewHeader(d.pipelineHdr, placeholderHeader, "--")
	setBoxText(d.pipelineQuality, placeholderPipeline+placeholderPipelineCounters)
	d.pipelineCorrected.SetText(placeholderCorrected)
	d.pipelineHarmonics.SetText(placeholderHarmonics)
}

// A clipped IPv4 can look like a different valid address. Limit the text
// area to the original header when the suffix cannot fit. tview calls this
// on every draw, including resizes between statistics snapshots.
func setOverviewHeader(tv *tview.TextView, header, ip string) {
	if tv == nil {
		return
	}
	if ip == "" {
		// Legacy SetStats supplies arbitrary text before the first snapshot.
		tv.SetDrawFunc(nil)
		setBoxText(tv, header)
		return
	}
	base := padLines(header)
	full := base + "  [yellow]IP[-]: " + ip
	baseWidth, fullWidth := tview.TaggedStringWidth(base), tview.TaggedStringWidth(full)
	tv.SetText(full)
	tv.SetDrawFunc(func(_ tcell.Screen, x, y, width, height int) (int, int, int, int) {
		inner := max(0, width-2)
		if inner < fullWidth {
			inner = min(inner, baseWidth)
		}
		return x + 1, y + 1, inner, max(0, height-2)
	})
}

func setBoxText(tv *tview.TextView, text string) {
	if tv == nil {
		return
	}
	tv.SetText(padLines(text))
}

func overviewSectionLines(lines []string, startMarker, endMarker string) []string {
	if len(lines) == 0 {
		return nil
	}
	start := -1
	end := -1
	for i, line := range lines {
		switch line {
		case startMarker:
			start = i
		case endMarker:
			end = i
		}
	}
	if start < 0 || end <= start+1 {
		return nil
	}
	return lines[start+1 : end]
}

func (d *DashboardV2) currentActivePage() string {
	if d == nil {
		return ""
	}
	if value := d.activePage.Load(); value != nil {
		if page, ok := value.(string); ok {
			return page
		}
	}
	return ""
}

func (d *DashboardV2) refreshVisiblePage(page string) {
	if d == nil {
		return
	}
	snap := d.overviewSnapshot()
	switch page {
	case "overview":
		d.updateOverviewSnapshot(snap)
		d.scheduleNetworkRefresh()
	case "ingest":
		d.updateIngestSnapshot(snap)
	case "pipeline":
		d.updatePipelineSnapshot(snap)
	case "events":
		d.updateEventsOverviewSnapshot(snap)
	}
}

func (d *DashboardV2) overviewSnapshot() *dashboardSnapshot {
	if d == nil {
		return nil
	}
	if snap := d.snapshot.Load(); snap != nil && snap.HasContent {
		return snap
	}
	d.statsMu.Lock()
	defer d.statsMu.Unlock()
	return buildDashboardSnapshot(time.Time{}, d.statsLines)
}

func addOverviewTopSections(root *tview.Flex, ingest *tview.TextView) {
	if root == nil || ingest == nil {
		return
	}
	root.AddItem(ingest, 6, 0, false)
}

func scrollTextView(target *tview.TextView, event *tcell.EventKey) bool {
	if target == nil || event == nil {
		return false
	}
	row, col := target.GetScrollOffset()
	page := 10
	_, _, _, height := target.GetInnerRect()
	if height > 0 {
		page = height - 1
		if page < 1 {
			page = 1
		}
	}
	switch event.Key() {
	case tcell.KeyUp:
		if row > 0 {
			row--
		}
	case tcell.KeyDown:
		row++
	case tcell.KeyPgUp:
		row -= page
		if row < 0 {
			row = 0
		}
	case tcell.KeyPgDn:
		row += page
	case tcell.KeyHome:
		row = 0
	case tcell.KeyEnd:
		row = 1 << 30
	case tcell.KeyRune:
		switch event.Rune() {
		case 'k':
			if row > 0 {
				row--
			}
		case 'j':
			row++
		default:
			return false
		}
	default:
		return false
	}
	target.ScrollTo(row, col)
	return true
}

func buildHelpOverlay() tview.Primitive {
	help := tview.NewTextView().SetDynamicColors(true).SetWrap(true)
	help.SetText(strings.TrimSpace(fmt.Sprintf(`
KEYBOARD HELP

NAVIGATION
  %sH%s Help   %sO%s Overview   %sI%s Ingest   %sP%s Pipeline   %sE%s Events
  Tab Next pane   Shift+Tab Previous pane   q / Ctrl+C Quit
  D Toggle Network diagnostics on Overview
  Ingest shows all path counts. Events shows GC timing.

SCROLLING
  ↑/↓ or k/j Scroll   PageUp/Down Fast scroll   Home/End Top/Bottom

PIPELINE METRICS (PLAIN ENGLISH)
  Primary Dedupe: Duplicate suppression at the main ingest gate.
  Secondary F/M/S: Broadcast dedupe output by policy (fast/med/slow).
  Call decisions: corrected, rejected, or retained evaluations.
    Shares describe current support. S uses separate recognition.
  Corrections: accepted call changes since process start.
  Unlicensed/Harmonics/Reputation: cumulative totals since process start.
  Stabilizer matrix: average turns per delayed spot.
    Rows: entry glyph ? / S / P. Columns: terminal glyph ? / S / P / V / C / B.
    Counts terminal release or timeout suppression, before output filtering.
    — means no observations. Refreshes with stats; reset clears the averages.
    Ordinary letters keep the strongest level reached for the unchanged call.
  The following counters are on the Pipeline page:
  Age drops: held spots discarded because they became too old.
  Retained letter: terminal letter kept above fresh evidence; not retries.
  Corrected output: no grid means a changed call reached an ordinary output
    lane without a DX grid. Counts spots, not recipients; reset clears it.
`, accentTag, accentReset, accentTag, accentReset, accentTag, accentReset, accentTag, accentReset, accentTag, accentReset)))
	help.SetBorder(true).SetTitle("Help")
	help.SetBorderColor(uiBorderColor)
	help.SetTitleColor(uiTitleColor)
	container := tview.NewFlex().
		AddItem(nil, 0, 1, false).
		AddItem(tview.NewFlex().SetDirection(tview.FlexRow).
			AddItem(nil, 0, 1, false).
			AddItem(help, 30, 1, true).
			AddItem(nil, 0, 1, false),
			60, 1, true).
		AddItem(nil, 0, 1, false)
	return container
}

func padLines(text string) string {
	if text == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(text) + 8)
	atLineStart := true
	for _, r := range text {
		if atLineStart && r != '\n' {
			b.WriteByte(' ')
		}
		b.WriteRune(r)
		if r == '\n' {
			atLineStart = true
		} else {
			atLineStart = false
		}
	}
	return b.String()
}

func accentText(text string) string {
	if text == "" {
		return ""
	}
	return accentTag + text + accentReset
}

type dashboardV2LineWriter struct {
	append func(string)
	mu     sync.Mutex
	buf    []byte
}

func (w *dashboardV2LineWriter) Write(p []byte) (int, error) {
	if w == nil || w.append == nil {
		return len(p), nil
	}
	w.mu.Lock()
	w.buf = append(w.buf, p...)
	data := w.buf
	w.mu.Unlock()

	for {
		idx := bytes.IndexByte(data, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimRight(string(data[:idx]), "\r")
		w.append(line)
		data = data[idx+1:]
	}
	w.mu.Lock()
	w.buf = data
	w.mu.Unlock()
	return len(p), nil
}
