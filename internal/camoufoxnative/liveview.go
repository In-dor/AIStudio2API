package camoufoxnative

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

const liveViewFrameInterval = 100 * time.Millisecond

const liveViewWriteTimeout = 10 * time.Second

// liveViewReadLimit 为登录窗口单条消息的大小上限，可容纳一次粘贴的文本
const liveViewReadLimit = 1 << 20

var liveViewFormat = map[string]any{"type": "image/jpeg", "quality": 0.8}

// liveViewCapabilities 让 alert、confirm 与 prompt 保持打开，由登录窗口中的用户处理
var liveViewCapabilities = map[string]any{"alwaysMatch": map[string]any{"unhandledPromptBehavior": map[string]any{
	"alert": "ignore", "confirm": "ignore", "prompt": "ignore",
}}}

var liveViewEvents = []string{
	"browsingContext.contextCreated", "browsingContext.contextDestroyed",
	"browsingContext.userPromptOpened", "browsingContext.userPromptClosed",
}

const liveViewMetaExpression = `JSON.stringify([location.href, document.title, innerWidth, innerHeight, devicePixelRatio])`

const (
	liveViewStarting = "starting"
	liveViewWaiting  = "waiting"
	// liveViewSaving 表示登录完成，正在授权 Drive 并保存认证状态
	liveViewSaving = "saving"
	// liveViewChecking 表示账户已保存，正在发一次生成请求核对账户状态
	liveViewChecking = "checking"
	// liveViewVerifying 表示官网要求验证，窗口停在验证页等待完成验证
	liveViewVerifying = "verifying"
	// liveViewBrowsing 表示交互式远程浏览器会话运行中，等待用户操作后保存并关闭
	liveViewBrowsing = "browsing"
)

var errLiveViewReplaced = errors.New("登录窗口已在其他连接中打开")

// LiveView 把无头隔离登录浏览器的画面推给管理页登录窗口，并把窗口中的输入转发给浏览器
type LiveView struct {
	mu          sync.Mutex
	status      string
	statusError string
	frame       *liveFrame
	frameSeq    int
	dialog      *liveDialog
	dialogSeq   int
	// contexts 为顶层页面，按打开顺序排列
	contexts []string
	// active 为当前显示与接收输入的顶层页面，空串时回退 contexts 最后一个
	active  string
	tabMeta map[string]liveTab
	tabsSeq int
	viewer  *liveViewer
	// hasHadViewer 与 disconnectedAt 跟踪远程窗口的接入与最近断开时刻，供交互浏览器会话执行空闲超时
	hasHadViewer   bool
	disconnectedAt time.Time
	now            func() time.Time
	inputs         []liveInput
	client         *bidiClient
	inputReady     chan struct{}
	// capture 在登录窗口连接、标签变化或页面对话框关闭时唤醒截图协程
	capture chan struct{}
	// finishCh 在用户点击“保存并关闭”或通过控制消息请求结束时关闭
	finishCh   chan struct{}
	finishOnce sync.Once
}

// liveTab 是顶层标签页或弹窗的标识与元数据
type liveTab struct {
	Context string `json:"context"`
	URL     string `json:"url"`
	Title   string `json:"title"`
}

// liveTabsMessage 是推送给远程窗口的当前标签页列表与激活项快照
type liveTabsMessage struct {
	Type   string    `json:"type"`
	Active string    `json:"active"`
	Tabs   []liveTab `json:"tabs"`
}

type liveViewer struct {
	wake chan struct{}
	done chan struct{}
}

// liveFrame 是一帧画面及其所属页面，宽高为 CSS 像素
type liveFrame struct {
	Type    string  `json:"type"`
	Context string  `json:"context"`
	URL     string  `json:"url"`
	Title   string  `json:"title"`
	Width   float64 `json:"width"`
	Height  float64 `json:"height"`
	Scale   float64 `json:"scale"`
	data    []byte
}

// liveDialog 是页面打开且等待用户处理的 alert、confirm 或 prompt
type liveDialog struct {
	Context string `json:"-"`
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Value   string `json:"value"`
}

// liveInput 是登录窗口发来的一条消息，坐标为画面中的 CSS 像素
type liveInput struct {
	Type    string  `json:"type"`
	Action  string  `json:"action"`
	Context string  `json:"context"`
	URL     string  `json:"url"`
	X       float64 `json:"x"`
	Y       float64 `json:"y"`
	Button  int     `json:"button"`
	DeltaX  float64 `json:"dx"`
	DeltaY  float64 `json:"dy"`
	Key     string  `json:"key"`
	Text    string  `json:"text"`
	Accept  bool    `json:"accept"`
}

// liveBatch 是对同一页面执行的一次 input.performActions
type liveBatch struct {
	context string
	source  map[string]any
}

func NewLiveView() *LiveView {
	return &LiveView{
		tabMeta:    make(map[string]liveTab),
		inputReady: make(chan struct{}, 1),
		capture:    make(chan struct{}, 1),
		finishCh:   make(chan struct{}),
	}
}

func (view *LiveView) nowTime() time.Time {
	if view != nil && view.now != nil {
		return view.now()
	}
	return time.Now()
}

// SetBrowsing 将远程窗口状态设为交互浏览中并通知已连接的窗口
func (view *LiveView) SetBrowsing() {
	view.setStatus(liveViewBrowsing)
}

// SetSaving 将远程窗口状态设为正在保存并通知已连接的窗口
func (view *LiveView) SetSaving() {
	view.setStatus(liveViewSaving)
}

// SetChecking 将远程窗口状态设为正在核对账户状态并通知已连接的窗口
func (view *LiveView) SetChecking() {
	view.setStatus(liveViewChecking)
}

// RequestFinish 幂等地触发交互浏览器的保存并关闭信号
func (view *LiveView) RequestFinish() {
	if view == nil {
		return
	}
	view.mu.Lock()
	if view.finishCh == nil {
		view.finishCh = make(chan struct{})
	}
	ch := view.finishCh
	view.mu.Unlock()
	view.finishOnce.Do(func() {
		close(ch)
	})
}

// FinishCh 返回交互浏览器的保存并关闭信号通道，view 为 nil 时返回 nil
func (view *LiveView) FinishCh() <-chan struct{} {
	if view == nil {
		return nil
	}
	view.mu.Lock()
	defer view.mu.Unlock()
	if view.finishCh == nil {
		view.finishCh = make(chan struct{})
	}
	return view.finishCh
}

// HasViewer 返回当前是否有已连接的远程窗口
func (view *LiveView) HasViewer() bool {
	if view == nil {
		return false
	}
	view.mu.Lock()
	defer view.mu.Unlock()
	return view.viewer != nil
}

// HasHadViewer 返回是否曾有远程窗口接入过
func (view *LiveView) HasHadViewer() bool {
	if view == nil {
		return false
	}
	view.mu.Lock()
	defer view.mu.Unlock()
	return view.hasHadViewer
}

// ViewerDisconnectedSince 返回最后一个远程窗口断开的时刻；当前仍有连接或从未接入过时返回零值
func (view *LiveView) ViewerDisconnectedSince() time.Time {
	if view == nil {
		return time.Time{}
	}
	view.mu.Lock()
	defer view.mu.Unlock()
	if view.viewer != nil {
		return time.Time{}
	}
	return view.disconnectedAt
}

func signal(channel chan struct{}) {
	select {
	case channel <- struct{}{}:
	default:
	}
}

// notify 唤醒当前登录窗口推送协程，调用方须持有 view.mu
func (view *LiveView) notify() {
	if view.viewer != nil {
		signal(view.viewer.wake)
	}
}

func (view *LiveView) setStatus(status string) {
	view.setStatusWithError(status, "")
}

// setStatusWithError 更新登录阶段与非致命核对错误
func (view *LiveView) setStatusWithError(status, errText string) {
	if view == nil {
		return
	}
	view.mu.Lock()
	defer view.mu.Unlock()
	view.status = status
	view.statusError = errText
	view.notify()
}

// Serve 把登录阶段、画面与页面对话框推给登录窗口连接并接收其输入，后连接的窗口替换先前的窗口；连接断开或 ctx 结束时关闭连接并返回
func (view *LiveView) Serve(ctx context.Context, connection *websocket.Conn) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	viewer := &liveViewer{wake: make(chan struct{}, 1), done: make(chan struct{})}
	view.mu.Lock()
	if view.viewer != nil {
		close(view.viewer.done)
	}
	view.viewer = viewer
	view.hasHadViewer = true
	view.disconnectedAt = time.Time{}
	view.mu.Unlock()
	defer func() {
		view.mu.Lock()
		if view.viewer == viewer {
			view.viewer = nil
			view.disconnectedAt = view.nowTime()
		}
		view.mu.Unlock()
	}()
	signal(viewer.wake)
	signal(view.capture)
	received := make(chan error, 1)
	go func() {
		received <- view.receive(connection)
		cancel()
	}()
	err := view.push(ctx, connection, viewer)
	_ = connection.Close()
	return errors.Join(err, <-received)
}

func (view *LiveView) receive(connection *websocket.Conn) error {
	connection.SetReadLimit(liveViewReadLimit)
	for {
		var input liveInput
		if err := connection.ReadJSON(&input); err != nil {
			return err
		}
		if input.Type == "dialog" {
			view.answerDialog(input.Accept, input.Text)
			continue
		}
		if input.Type == "finish" {
			view.RequestFinish()
			continue
		}
		view.enqueue(input)
	}
}

// enqueue 把输入排入转发队列，连续的指针移动只保留最后一次，同一位置连续的滚动合并
func (view *LiveView) enqueue(input liveInput) {
	view.mu.Lock()
	defer view.mu.Unlock()
	if count := len(view.inputs); count > 0 {
		last := &view.inputs[count-1]
		if last.Context == input.Context && last.Type == input.Type {
			switch {
			case input.Type == "pointer" && input.Action == "move" && last.Action == "move":
				*last = input
				return
			case input.Type == "wheel" && last.X == input.X && last.Y == input.Y:
				last.DeltaX += input.DeltaX
				last.DeltaY += input.DeltaY
				return
			}
		}
	}
	view.inputs = append(view.inputs, input)
	signal(view.inputReady)
}

// tabsSnapshotLocked 构造当前标签页列表与激活项消息，调用方须持有 view.mu
func (view *LiveView) tabsSnapshotLocked() liveTabsMessage {
	tabs := make([]liveTab, 0, len(view.contexts))
	for _, id := range view.contexts {
		meta, ok := view.tabMeta[id]
		if !ok {
			meta = liveTab{Context: id}
		} else {
			meta.Context = id
		}
		tabs = append(tabs, meta)
	}
	return liveTabsMessage{
		Type:   "tabs",
		Active: view.activeContextLocked(),
		Tabs:   tabs,
	}
}

// activeContextLocked 返回当前激活的顶层页面，调用方须持有 view.mu
func (view *LiveView) activeContextLocked() string {
	if view.active != "" && slices.Contains(view.contexts, view.active) {
		return view.active
	}
	if len(view.contexts) == 0 {
		return ""
	}
	return view.contexts[len(view.contexts)-1]
}

// push 在状态变化时向登录窗口写出登录阶段、页面对话框、标签页列表与最新一帧画面
func (view *LiveView) push(ctx context.Context, connection *websocket.Conn, viewer *liveViewer) error {
	status, statusError, frameSeq, dialogSeq, tabsSeq := "", "", 0, 0, 0
	write := func(messageType int, data []byte) error {
		if err := connection.SetWriteDeadline(time.Now().Add(liveViewWriteTimeout)); err != nil {
			return err
		}
		return connection.WriteMessage(messageType, data)
	}
	writeJSON := func(value any) error {
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		return write(websocket.TextMessage, encoded)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-viewer.done:
			return errLiveViewReplaced
		case <-viewer.wake:
		}
		view.mu.Lock()
		currentStatus, currentError, frame, currentFrame, dialog, currentDialog, currentTabsSeq := view.status, view.statusError, view.frame, view.frameSeq, view.dialog, view.dialogSeq, view.tabsSeq
		var tabsMsg liveTabsMessage
		sendTabs := currentTabsSeq != tabsSeq
		if sendTabs {
			tabsMsg = view.tabsSnapshotLocked()
		}
		view.mu.Unlock()
		if currentStatus != status || currentError != statusError {
			message := map[string]any{"type": "status", "status": currentStatus}
			if currentError != "" {
				message["error"] = currentError
			}
			if err := writeJSON(message); err != nil {
				return err
			}
			status, statusError = currentStatus, currentError
		}
		if currentDialog != dialogSeq {
			if err := writeJSON(map[string]any{"type": "dialog", "dialog": dialog}); err != nil {
				return err
			}
			dialogSeq = currentDialog
		}
		if sendTabs {
			if err := writeJSON(tabsMsg); err != nil {
				return err
			}
			tabsSeq = currentTabsSeq
		}
		if currentFrame != frameSeq && frame != nil {
			if err := writeJSON(frame); err != nil {
				return err
			}
			if err := write(websocket.BinaryMessage, frame.data); err != nil {
				return err
			}
			frameSeq = currentFrame
		}
	}
}

// answerDialog 关闭页面对话框；由 receive 直接调用，避免被等待对话框关闭的输入协程阻塞
func (view *LiveView) answerDialog(accept bool, text string) {
	view.mu.Lock()
	dialog, client := view.dialog, view.client
	view.mu.Unlock()
	if dialog == nil || client == nil {
		return
	}
	params := map[string]any{"context": dialog.Context, "accept": accept}
	if dialog.Kind == "prompt" && accept {
		params["userText"] = text
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = client.command(ctx, "browsingContext.handleUserPrompt", params)
}

func (view *LiveView) observe(message map[string]any) {
	method, _ := message["method"].(string)
	params, _ := message["params"].(map[string]any)
	contextID, _ := params["context"].(string)
	view.mu.Lock()
	defer view.mu.Unlock()
	switch method {
	case "browsingContext.contextCreated":
		if params["parent"] == nil && contextID != "" {
			if !slices.Contains(view.contexts, contextID) {
				view.contexts = append(view.contexts, contextID)
			}
			view.active = contextID
			if view.tabMeta == nil {
				view.tabMeta = make(map[string]liveTab)
			}
			meta := view.tabMeta[contextID]
			meta.Context = contextID
			if rawURL, _ := params["url"].(string); rawURL != "" {
				meta.URL = rawURL
			}
			view.tabMeta[contextID] = meta
			view.tabsSeq++
			view.notify()
			signal(view.capture)
		}
	case "browsingContext.contextDestroyed":
		existed := slices.Contains(view.contexts, contextID)
		view.contexts = slices.DeleteFunc(view.contexts, func(item string) bool { return item == contextID })
		delete(view.tabMeta, contextID)
		if view.active == contextID {
			if len(view.contexts) > 0 {
				view.active = view.contexts[len(view.contexts)-1]
			} else {
				view.active = ""
			}
		}
		if existed {
			view.tabsSeq++
			view.notify()
			signal(view.capture)
		}
		if view.dialog != nil && view.dialog.Context == contextID {
			view.closeDialog()
		}
	case "browsingContext.userPromptOpened":
		if handler, _ := params["handler"].(string); handler != "ignore" {
			return
		}
		kind, _ := params["type"].(string)
		text, _ := params["message"].(string)
		value, _ := params["defaultValue"].(string)
		view.dialog = &liveDialog{Context: contextID, Kind: kind, Message: text, Value: value}
		view.dialogSeq++
		view.notify()
	case "browsingContext.userPromptClosed":
		if view.dialog != nil && view.dialog.Context == contextID {
			view.closeDialog()
		}
	}
}

// closeDialog 清除页面对话框并恢复截图，调用方须持有 view.mu
func (view *LiveView) closeDialog() {
	view.dialog = nil
	view.dialogSeq++
	view.notify()
	signal(view.capture)
}

// attach 把登录浏览器接到 LiveView：订阅顶层页面与对话框事件，开始截图与输入转发；返回的函数停止并等待这些协程
func (view *LiveView) attach(ctx context.Context, client *bidiClient, root string) (func(), error) {
	view.mu.Lock()
	view.contexts = []string{root}
	view.active = root
	view.tabMeta = map[string]liveTab{root: {Context: root}}
	view.tabsSeq++
	view.client = client
	view.notify()
	view.mu.Unlock()
	client.setListener(view.observe)
	if _, err := client.command(ctx, "session.subscribe", map[string]any{"events": liveViewEvents}); err != nil {
		return nil, err
	}
	loopCtx, cancel := context.WithCancel(ctx)
	var group sync.WaitGroup
	group.Go(func() { view.runFrames(loopCtx, client) })
	group.Go(func() { view.runInputs(loopCtx, client) })
	return func() {
		cancel()
		group.Wait()
		view.mu.Lock()
		view.client = nil
		view.inputs = nil
		view.mu.Unlock()
	}, nil
}

func (view *LiveView) watched() bool {
	view.mu.Lock()
	defer view.mu.Unlock()
	return view.viewer != nil && view.dialog == nil
}

func (view *LiveView) hasDialog() bool {
	if view == nil {
		return false
	}
	view.mu.Lock()
	defer view.mu.Unlock()
	return view.dialog != nil
}

func (view *LiveView) activeContext() string {
	view.mu.Lock()
	defer view.mu.Unlock()
	return view.activeContextLocked()
}

func (view *LiveView) runFrames(ctx context.Context, client *bidiClient) {
	for {
		if !view.watched() {
			select {
			case <-ctx.Done():
				return
			case <-view.capture:
			}
			continue
		}
		started := time.Now()
		view.captureFrame(ctx, client)
		delay := liveViewFrameInterval - time.Since(started)
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-view.capture:
				timer.Stop()
			case <-timer.C:
			}
		}
	}
}

func (view *LiveView) captureFrame(ctx context.Context, client *bidiClient) {
	contextID := view.activeContext()
	if contextID == "" {
		return
	}
	shot, err := client.command(ctx, "browsingContext.captureScreenshot", map[string]any{"context": contextID, "format": liveViewFormat})
	if err != nil {
		return
	}
	encoded, _ := shot["data"].(string)
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return
	}
	view.mu.Lock()
	previous := view.frame
	view.mu.Unlock()
	if previous != nil && previous.Context == contextID && bytes.Equal(previous.data, data) {
		return
	}
	frame := &liveFrame{Type: "frame", Context: contextID, data: data}
	if !frame.readMeta(ctx, client) {
		if previous == nil || previous.Context != contextID {
			return
		}
		frame.URL, frame.Title, frame.Width, frame.Height, frame.Scale = previous.URL, previous.Title, previous.Width, previous.Height, previous.Scale
	}
	view.mu.Lock()
	view.frame = frame
	view.frameSeq++
	if view.tabMeta == nil {
		view.tabMeta = make(map[string]liveTab)
	}
	prevTab := view.tabMeta[contextID]
	if prevTab.Context != contextID || prevTab.URL != frame.URL || prevTab.Title != frame.Title {
		view.tabMeta[contextID] = liveTab{Context: contextID, URL: frame.URL, Title: frame.Title}
		view.tabsSeq++
	}
	view.notify()
	view.mu.Unlock()
}

func (frame *liveFrame) readMeta(ctx context.Context, client *bidiClient) bool {
	encoded, err := client.evaluateString(ctx, frame.Context, liveViewMetaExpression)
	if err != nil {
		return false
	}
	var meta []any
	if json.Unmarshal([]byte(encoded), &meta) != nil || len(meta) != 5 {
		return false
	}
	frame.URL, _ = meta[0].(string)
	frame.Title, _ = meta[1].(string)
	frame.Width, _ = meta[2].(float64)
	frame.Height, _ = meta[3].(float64)
	frame.Scale, _ = meta[4].(float64)
	return frame.Width > 0 && frame.Height > 0
}

func (view *LiveView) runInputs(ctx context.Context, client *bidiClient) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-view.inputReady:
		}
		view.mu.Lock()
		inputs := view.inputs
		view.inputs = nil
		view.mu.Unlock()
		var pendingActions []liveInput
		flushActions := func() bool {
			if len(pendingActions) == 0 {
				return true
			}
			view.mu.Lock()
			frame, contexts, active := view.frame, slices.Clone(view.contexts), view.activeContextLocked()
			view.mu.Unlock()
			batches := liveBatches(pendingActions, frame, active)
			pendingActions = pendingActions[:0]
			for _, batch := range batches {
				if !slices.Contains(contexts, batch.context) {
					continue
				}
				_, _ = client.command(ctx, "input.performActions", map[string]any{
					"context": batch.context, "actions": []map[string]any{batch.source},
				})
				if ctx.Err() != nil {
					return false
				}
			}
			return true
		}
		for _, input := range inputs {
			switch input.Type {
			case "navigate", "history", "tab", "finish":
				if !flushActions() {
					return
				}
				view.handleControlInput(ctx, client, input)
				if ctx.Err() != nil {
					return
				}
			default:
				pendingActions = append(pendingActions, input)
			}
		}
		if !flushActions() {
			return
		}
	}
}

// handleControlInput 执行导航、历史、标签页管理与保存退出等浏览器控制指令
func (view *LiveView) handleControlInput(ctx context.Context, client *bidiClient, input liveInput) {
	switch input.Type {
	case "finish":
		view.RequestFinish()
	case "navigate":
		cleanURL, ok := sanitizeBrowseURL(input.URL)
		if !ok {
			return
		}
		target := view.resolveTargetContext(input.Context)
		if target == "" {
			return
		}
		_, _ = client.command(ctx, "browsingContext.navigate", map[string]any{
			"context": target,
			"url":     cleanURL,
			"wait":    "none",
		})
		signal(view.capture)
	case "history":
		target := view.resolveTargetContext(input.Context)
		if target == "" {
			return
		}
		switch input.Action {
		case "back":
			_, _ = client.command(ctx, "browsingContext.traverseHistory", map[string]any{
				"context": target,
				"delta":   -1,
			})
			signal(view.capture)
		case "forward":
			_, _ = client.command(ctx, "browsingContext.traverseHistory", map[string]any{
				"context": target,
				"delta":   1,
			})
			signal(view.capture)
		case "reload":
			_, _ = client.command(ctx, "browsingContext.reload", map[string]any{
				"context": target,
				"wait":    "none",
			})
			signal(view.capture)
		}
	case "tab":
		switch input.Action {
		case "select":
			if input.Context == "" {
				return
			}
			view.mu.Lock()
			if !slices.Contains(view.contexts, input.Context) {
				view.mu.Unlock()
				return
			}
			view.active = input.Context
			view.tabsSeq++
			view.notify()
			view.mu.Unlock()
			_, _ = client.command(ctx, "browsingContext.activate", map[string]any{"context": input.Context})
			signal(view.capture)
		case "close":
			if input.Context == "" {
				return
			}
			view.mu.Lock()
			canClose := len(view.contexts) > 1 && slices.Contains(view.contexts, input.Context)
			view.mu.Unlock()
			if !canClose {
				return
			}
			_, _ = client.command(ctx, "browsingContext.close", map[string]any{"context": input.Context})
			view.mu.Lock()
			if len(view.contexts) > 1 && slices.Contains(view.contexts, input.Context) {
				view.contexts = slices.DeleteFunc(view.contexts, func(item string) bool { return item == input.Context })
				delete(view.tabMeta, input.Context)
				if view.active == input.Context {
					if len(view.contexts) > 0 {
						view.active = view.contexts[len(view.contexts)-1]
					} else {
						view.active = ""
					}
				}
				view.tabsSeq++
				view.notify()
				if view.dialog != nil && view.dialog.Context == input.Context {
					view.closeDialog()
				}
			}
			view.mu.Unlock()
			signal(view.capture)
		}
	}
}

func (view *LiveView) resolveTargetContext(requested string) string {
	view.mu.Lock()
	defer view.mu.Unlock()
	if requested != "" {
		if slices.Contains(view.contexts, requested) {
			return requested
		}
		return ""
	}
	return view.activeContextLocked()
}

var blockedBrowseSchemes = map[string]struct{}{
	"javascript":    {},
	"data":          {},
	"file":          {},
	"about":         {},
	"vbscript":      {},
	"blob":          {},
	"chrome":        {},
	"moz-extension": {},
	"resource":      {},
	"view-source":   {},
	"mailto":        {},
	"tel":           {},
	"ftp":           {},
	"ws":            {},
	"wss":           {},
}

// sanitizeBrowseURL 清洗并校验导航地址：自动为无协议域名补全 https://，仅允许带非空主机的 http/https 地址
func sanitizeBrowseURL(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n") {
		return "", false
	}
	candidate := trimmed
	if !strings.Contains(candidate, "://") {
		if strings.HasPrefix(candidate, "//") {
			return "", false
		}
		if colon := strings.IndexByte(candidate, ':'); colon > 0 {
			prefix := strings.ToLower(candidate[:colon])
			if _, blocked := blockedBrowseSchemes[prefix]; blocked {
				return "", false
			}
			rest := candidate[colon+1:]
			portEnd := strings.IndexAny(rest, "/?#")
			portText := rest
			if portEnd >= 0 {
				portText = rest[:portEnd]
			}
			if portText == "" {
				return "", false
			}
			if port, err := strconv.Atoi(portText); err != nil || port <= 0 || port > 65535 {
				return "", false
			}
		} else if colon == 0 {
			return "", false
		}
		candidate = "https://" + candidate
	}
	parsed, err := url.Parse(candidate)
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(parsed.Scheme)
	if (scheme != "http" && scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" {
		return "", false
	}
	parsed.Scheme = scheme
	return parsed.String(), true
}

// liveBatches 把连续的同类输入合成对同一页面的一次 input.performActions，坐标按该页面最新一帧的视口取整并限制在视口内
func liveBatches(inputs []liveInput, frame *liveFrame, active string) []liveBatch {
	var batches []liveBatch
	for _, input := range inputs {
		target := input.Context
		if target == "" {
			target = active
		}
		x, y := livePoint(input, frame, target)
		var actions []map[string]any
		kind := input.Type
		switch input.Type {
		case "pointer":
			move := map[string]any{"type": "pointerMove", "x": x, "y": y}
			switch input.Action {
			case "move":
				actions = []map[string]any{move}
			case "down":
				actions = []map[string]any{move, {"type": "pointerDown", "button": input.Button}}
			case "up":
				actions = []map[string]any{move, {"type": "pointerUp", "button": input.Button}}
			}
		case "wheel":
			actions = []map[string]any{{
				"type": "scroll", "x": x, "y": y,
				"deltaX": int(math.Round(input.DeltaX)), "deltaY": int(math.Round(input.DeltaY)),
			}}
		case "key":
			if value, ok := webDriverKey(input.Key); ok && (input.Action == "down" || input.Action == "up") {
				action := "keyDown"
				if input.Action == "up" {
					action = "keyUp"
				}
				actions = []map[string]any{{"type": action, "value": value}}
			}
		case "text":
			kind = "key"
			actions = textActions(input.Text)
		}
		if len(actions) == 0 {
			continue
		}
		if count := len(batches); count > 0 && batches[count-1].context == target && batches[count-1].source["type"] == kind {
			source := batches[count-1].source
			source["actions"] = append(source["actions"].([]map[string]any), actions...)
			continue
		}
		batches = append(batches, liveBatch{context: target, source: liveSource(kind, actions)})
	}
	return batches
}

func livePoint(input liveInput, frame *liveFrame, target string) (int, int) {
	x, y := int(math.Round(input.X)), int(math.Round(input.Y))
	if frame != nil && frame.Context == target {
		x = min(max(x, 0), max(int(frame.Width)-1, 0))
		y = min(max(y, 0), max(int(frame.Height)-1, 0))
	}
	return x, y
}

func liveSource(kind string, actions []map[string]any) map[string]any {
	switch kind {
	case "pointer":
		return map[string]any{"type": "pointer", "id": "mouse", "parameters": map[string]any{"pointerType": "mouse"}, "actions": actions}
	case "wheel":
		return map[string]any{"type": "wheel", "id": "wheel", "actions": actions}
	default:
		return map[string]any{"type": "key", "id": "keyboard", "actions": actions}
	}
}

func textActions(text string) []map[string]any {
	var actions []map[string]any
	for _, char := range text {
		value := string(char)
		switch {
		case char == '\n':
			value = webDriverKeys["Enter"]
		case char == '\t':
			value = webDriverKeys["Tab"]
		case char < 0x20 || char == 0x7f:
			continue
		}
		actions = append(actions, map[string]any{"type": "keyDown", "value": value}, map[string]any{"type": "keyUp", "value": value})
	}
	return actions
}

// webDriverKeys 把 KeyboardEvent.key 的命名键映射到 WebDriver 键码点
var webDriverKeys = map[string]string{
	"Cancel": "\uE001", "Help": "\uE002", "Backspace": "\uE003", "Tab": "\uE004", "Clear": "\uE005",
	"Enter": "\uE007", "Shift": "\uE008", "Control": "\uE009", "Alt": "\uE00A", "Pause": "\uE00B",
	"Escape": "\uE00C", "PageUp": "\uE00E", "PageDown": "\uE00F", "End": "\uE010", "Home": "\uE011",
	"ArrowLeft": "\uE012", "ArrowUp": "\uE013", "ArrowRight": "\uE014", "ArrowDown": "\uE015",
	"Insert": "\uE016", "Delete": "\uE017",
	"F1": "\uE031", "F2": "\uE032", "F3": "\uE033", "F4": "\uE034", "F5": "\uE035", "F6": "\uE036",
	"F7": "\uE037", "F8": "\uE038", "F9": "\uE039", "F10": "\uE03A", "F11": "\uE03B", "F12": "\uE03C",
	"Meta": "\uE03D", "ZenkakuHankaku": "\uE040",
}

func webDriverKey(key string) (string, bool) {
	if value, ok := webDriverKeys[key]; ok {
		return value, true
	}
	if utf8.RuneCountInString(key) == 1 {
		return key, true
	}
	return "", false
}
