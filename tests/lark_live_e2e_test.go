package lark_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/open-bazaar/test-bazaar-plugin/pkg/bcnacceptance"
)

const (
	larkAPIBase     = "https://open.feishu.cn/open-apis/"
	liveWaitTimeout = 180 * time.Second
	reconnectWait   = 240 * time.Second
)

type larkApp struct {
	client *http.Client
	appID  string
	secret string
	token  string
}

func newLarkApp(appID, secret string) *larkApp {
	return &larkApp{
		client: &http.Client{Timeout: 45 * time.Second},
		appID:  appID,
		secret: secret,
	}
}

func (a *larkApp) authHeader(ctx context.Context) (string, error) {
	if a.token != "" {
		return "Bearer " + a.token, nil
	}
	body, _ := json.Marshal(map[string]string{
		"app_id":     a.appID,
		"app_secret": a.secret,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, larkAPIBase+"auth/v3/tenant_access_token/internal", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var env struct {
		Code  int    `json:"code"`
		Msg   string `json:"msg"`
		Token string `json:"tenant_access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return "", err
	}
	if env.Code != 0 || env.Token == "" {
		return "", fmt.Errorf("tenant_access_token failed (%d): %s", env.Code, env.Msg)
	}
	a.token = env.Token
	return "Bearer " + a.token, nil
}

func (a *larkApp) call(ctx context.Context, method, path string, query url.Values, payload any) (map[string]any, error) {
	auth, err := a.authHeader(ctx)
	if err != nil {
		return nil, err
	}
	target := larkAPIBase + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", auth)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var env struct {
		Code int            `json:"code"`
		Msg  string         `json:"msg"`
		Data map[string]any `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return nil, err
	}
	if env.Code != 0 {
		return nil, fmt.Errorf("lark %s failed (%d): %s", path, env.Code, env.Msg)
	}
	if env.Data == nil {
		return map[string]any{}, nil
	}
	return env.Data, nil
}

func (a *larkApp) send(ctx context.Context, chatID, msgType string, content map[string]any) (map[string]any, error) {
	raw, err := json.Marshal(content)
	if err != nil {
		return nil, err
	}
	return a.call(ctx, http.MethodPost, "im/v1/messages", url.Values{"receive_id_type": {"chat_id"}}, map[string]any{
		"receive_id": chatID,
		"msg_type":   msgType,
		"content":    string(raw),
	})
}

func (a *larkApp) reply(ctx context.Context, messageID, text string, inThread bool) (map[string]any, error) {
	raw, _ := json.Marshal(map[string]string{"text": text})
	return a.call(ctx, http.MethodPost, "im/v1/messages/"+url.PathEscape(messageID)+"/reply", nil, map[string]any{
		"msg_type":        "text",
		"content":         string(raw),
		"reply_in_thread": inThread,
	})
}

func (a *larkApp) messages(ctx context.Context, kind, container string) ([]map[string]any, error) {
	data, err := a.call(ctx, http.MethodGet, "im/v1/messages", url.Values{
		"container_id_type": {kind},
		"container_id":      {container},
		"sort_type":         {"ByCreateTimeDesc"},
		"page_size":         {"50"},
	}, nil)
	if err != nil {
		return nil, err
	}
	rawItems, _ := data["items"].([]any)
	out := make([]map[string]any, 0, len(rawItems))
	for i := len(rawItems) - 1; i >= 0; i-- {
		if m, ok := rawItems[i].(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out, nil
}

func (a *larkApp) uploadImage(ctx context.Context, filename string, data []byte) (string, error) {
	auth, err := a.authHeader(ctx)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("image_type", "message")
	fw, err := mw.CreateFormFile("image", filename)
	if err != nil {
		return "", err
	}
	if _, err := fw.Write(data); err != nil {
		return "", err
	}
	if err := mw.Close(); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, larkAPIBase+"im/v1/images", &buf)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", auth)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := a.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var env struct {
		Code int            `json:"code"`
		Msg  string         `json:"msg"`
		Data map[string]any `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return "", err
	}
	if env.Code != 0 {
		return "", fmt.Errorf("uploadImage failed (%d): %s", env.Code, env.Msg)
	}
	key, _ := env.Data["image_key"].(string)
	if key == "" {
		return "", fmt.Errorf("uploadImage missing image_key")
	}
	return key, nil
}

func (a *larkApp) download(ctx context.Context, msg map[string]any, kind string) ([]byte, error) {
	auth, err := a.authHeader(ctx)
	if err != nil {
		return nil, err
	}
	bodyMap, _ := msg["body"].(map[string]any)
	rawContent, _ := bodyMap["content"].(string)
	var content map[string]any
	if err := json.Unmarshal([]byte(rawContent), &content); err != nil {
		return nil, err
	}
	key, _ := content[kind+"_key"].(string)
	mid, _ := msg["message_id"].(string)
	target := larkAPIBase + "im/v1/messages/" + url.PathEscape(mid) + "/resources/" + url.PathEscape(key) + "?type=" + url.QueryEscape(kind)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", auth)
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download status %d", resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func seedImage(seed []byte) image.Image {
	const size = 32
	img := image.NewNRGBA(image.Rect(0, 0, size, size))
	for y := 0; y < size; y++ {
		for x := 0; x < size; x++ {
			base := (x*3 + y) % len(seed)
			img.SetNRGBA(x, y, color.NRGBA{
				R: seed[base],
				G: seed[(base+1)%len(seed)],
				B: seed[(base+2)%len(seed)],
				A: 255,
			})
		}
	}
	return img
}

func seedPNG(seed []byte) []byte {
	var buf bytes.Buffer
	_ = png.Encode(&buf, seedImage(seed))
	return buf.Bytes()
}

func seedJPEG(seed []byte) []byte {
	var buf bytes.Buffer
	_ = jpeg.Encode(&buf, seedImage(seed), &jpeg.Options{Quality: 90})
	return buf.Bytes()
}

func renderedPost(item map[string]any) string {
	bodyMap, _ := item["body"].(map[string]any)
	rawContent, _ := bodyMap["content"].(string)
	var post struct {
		Content [][]struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(rawContent), &post); err != nil {
		return rawContent
	}
	rows := make([]string, 0, len(post.Content))
	for _, row := range post.Content {
		var sb strings.Builder
		for _, node := range row {
			sb.WriteString(node.Text)
		}
		rows = append(rows, sb.String())
	}
	return strings.Join(rows, "\n")
}

func nestedMap(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	sub, _ := m[key].(map[string]any)
	return sub
}

func parseCreateTime(item map[string]any) int64 {
	s, _ := item["create_time"].(string)
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func parseProviderThread(v string) (botID, chatID, threadID string, ok bool) {
	parts := strings.Split(v, ":")
	if len(parts) != 7 || parts[0] != "lark" || parts[1] != "bot" || parts[3] != "chat" || parts[5] != "thread" {
		return "", "", "", false
	}
	b, err1 := url.PathUnescape(parts[2])
	c, err2 := url.PathUnescape(parts[4])
	t, err3 := url.PathUnescape(parts[6])
	if err1 != nil || err2 != nil || err3 != nil {
		return "", "", "", false
	}
	return b, c, t, true
}

func randomMarker() string {
	return "e2e-" + bcnacceptance.RandomHex(6)
}

func TestLiveLarkE2E(t *testing.T) {
	testedID := strings.TrimSpace(os.Getenv("LARK_TEST_APP_ID"))
	testedSecret := strings.TrimSpace(os.Getenv("LARK_TEST_APP_SECRET"))
	driverID := strings.TrimSpace(os.Getenv("LARK_DRIVER_APP_ID"))
	driverSecret := strings.TrimSpace(os.Getenv("LARK_DRIVER_APP_SECRET"))
	chatID := strings.TrimSpace(os.Getenv("LARK_TEST_CHAT_ID"))
	if testedID == "" || testedSecret == "" || driverID == "" || driverSecret == "" || chatID == "" {
		if os.Getenv("BCN_REQUIRE_LIVE_E2E") == "1" {
			t.Fatal("missing required LARK_TEST_APP_ID / LARK_TEST_APP_SECRET / LARK_DRIVER_APP_ID / LARK_DRIVER_APP_SECRET / LARK_TEST_CHAT_ID")
		}
		t.Skip("live Lark E2E secrets/vars not configured")
	}

	bcnBin, err := bcnacceptance.ResolveBCNBin("")
	if err != nil {
		t.Fatalf("resolve bcn binary: %v", err)
	}
	pluginDir := strings.TrimSpace(os.Getenv("BCN_CHANNEL_PLUGIN_DIR"))
	if pluginDir == "" {
		pluginDir = ".."
	}
	fixtureHarnessDir := strings.TrimSpace(os.Getenv("BCN_FIXTURE_HARNESS_DIR"))
	if fixtureHarnessDir == "" {
		t.Fatal("BCN_FIXTURE_HARNESS_DIR is required (run via open-bazaar/test-bazaar-plugin/channel)")
	}

	artDir, err := bcnacceptance.ArtifactDir("", "lark")
	if err != nil {
		t.Fatalf("artifact dir: %v", err)
	}
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	const agentID = "lark-test"

	larkZip := filepath.Join(tmp, "lark.zip")
	harnessZip := filepath.Join(tmp, "e2e-harness.zip")
	if _, err := bcnacceptance.PackagePluginDir(pluginDir, larkZip); err != nil {
		t.Fatalf("package lark plugin: %v", err)
	}
	if _, err := bcnacceptance.PackagePluginDir(fixtureHarnessDir, harnessZip); err != nil {
		t.Fatalf("package fixture harness: %v", err)
	}
	for _, z := range []string{larkZip, harnessZip} {
		if _, err := bcnacceptance.InstallPluginZip(bcnBin, homeDir, z); err != nil {
			t.Fatalf("install %s: %v", filepath.Base(z), err)
		}
	}

	expectedAttachment, err := os.ReadFile(filepath.Join(fixtureHarnessDir, "attachment.txt"))
	if err != nil {
		t.Fatalf("read fixture attachment.txt: %v", err)
	}
	wsDir := filepath.Join(homeDir, "workspaces", agentID)
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		t.Fatalf("mkdir workspace: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "attachment.txt"), expectedAttachment, 0o600); err != nil {
		t.Fatalf("write workspace attachment.txt: %v", err)
	}

	driver := newLarkApp(driverID, driverSecret)
	var activeNode *bcnacceptance.RunningBCN
	t.Cleanup(func() {
		if activeNode != nil {
			activeNode.DumpEventsToFile(filepath.Join(artDir, "audit-final.jsonl"))
			_ = activeNode.Stop()
		}
	})

	answers := func(text string) func(map[string]any) bool {
		return func(item map[string]any) bool {
			sender := nestedMap(item, "sender")
			body := nestedMap(item, "body")
			content, _ := body["content"].(string)
			return fmt.Sprint(sender["id"]) == testedID && strings.Contains(content, text)
		}
	}

	sentAfter := func(asked map[string]any, msgType string) func(map[string]any) bool {
		askedTime := parseCreateTime(asked)
		return func(item map[string]any) bool {
			sender := nestedMap(item, "sender")
			return fmt.Sprint(sender["id"]) == testedID &&
				fmt.Sprint(item["msg_type"]) == msgType &&
				parseCreateTime(item) >= askedTime
		}
	}

	waitPosted := func(match func(map[string]any) bool, threadID string) map[string]any {
		t.Helper()
		kind, container := "chat", chatID
		if threadID != "" {
			kind, container = "thread", threadID
		}
		deadline := time.Now().Add(liveWaitTimeout)
		for time.Now().Before(deadline) {
			items, err := driver.messages(context.Background(), kind, container)
			if err == nil {
				for _, item := range items {
					if match(item) {
						return item
					}
				}
			}
			time.Sleep(2 * time.Second)
		}
		t.Fatalf("timed out waiting for Lark message in %s %s\n%s", kind, container, activeNode.LogText())
		return nil
	}

	// Send a message BEFORE starting bcn so its parent is guaranteed absent from local DB
	// and Step 4 genuinely proves REST get_message quoted-parent backfill.
	qMarker := randomMarker()
	prestartOrig, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": qMarker + " prestart original"})
	if err != nil {
		t.Fatalf("driver send prestart original: %v", err)
	}

	// 1. Start node with app_secret_env and verify channel.connection.connected.
	if err := bcnacceptance.WriteChannelNodeConfig(homeDir, agentID, "Lark Test", "lark", map[string]any{
		"app_id":         testedID,
		"app_secret_env": "LARK_TEST_APP_SECRET",
	}); err != nil {
		t.Fatalf("write env config: %v", err)
	}
	activeNode, err = bcnacceptance.StartBCNNode(bcnBin, homeDir, map[string]string{
		"LARK_TEST_APP_SECRET": testedSecret,
	}, filepath.Join(artDir, "node-env.log"))
	if err != nil {
		t.Fatalf("start node-env: %v", err)
	}

	connEv, err := activeNode.WaitEvent(liveWaitTimeout, 0, func(ev bcnacceptance.AuditEvent) bool {
		return ev.Name == "channel.connection.connected"
	})
	if err != nil {
		t.Fatalf("wait channel.connection.connected: %v\n%s", err, activeNode.LogText())
	}
	firstConnectedAt := time.Now()
	ident := nestedMap(connEv.Payload, "identity")
	if strings.TrimSpace(fmt.Sprint(ident["id"])) == "" {
		t.Fatalf("connected identity missing id: %+v", ident)
	}

	// 2. Pending group review -> approve.
	openMarker := randomMarker()
	if _, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": openMarker + " open"}); err != nil {
		t.Fatalf("driver send open: %v", err)
	}
	openedEv, err := activeNode.WaitEvent(liveWaitTimeout, 0, func(ev bcnacceptance.AuditEvent) bool {
		if ev.Name != "channel.inbound.persisted" {
			return false
		}
		corr := nestedMap(ev.Payload, "correlation")
		_, c, th, ok := parseProviderThread(fmt.Sprint(corr["provider_thread_id"]))
		return ok && c == chatID && th == "0"
	})
	if err != nil {
		t.Fatalf("wait group persisted: %v\n%s", err, activeNode.LogText())
	}
	if meta := nestedMap(openedEv.Payload, "metadata"); fmt.Sprint(meta["review"]) != "pending" {
		t.Fatalf("initial review = %v, want pending", meta["review"])
	}
	if _, err := bcnacceptance.RunBCN(bcnBin, homeDir, nil, "agent", "review", "approve", openedEv.Str("thread_id")); err != nil {
		t.Fatalf("approve group review: %v", err)
	}

	// 3. Reply referencing asked message.
	replyMarker := randomMarker()
	asked, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": replyMarker + " reply"})
	if err != nil {
		t.Fatalf("driver send reply: %v", err)
	}
	answer := waitPosted(answers(replyMarker+" reply"), "")
	if fmt.Sprint(answer["parent_id"]) != fmt.Sprint(asked["message_id"]) {
		t.Fatalf("reply parent_id = %v, want %v", answer["parent_id"], asked["message_id"])
	}

	// 4. Quoted parent backfill for a message sent before bcn started (genuinely absent from local DB).
	beforeQuote := activeNode.EventCount()
	if _, err := driver.reply(context.Background(), fmt.Sprint(prestartOrig["message_id"]), qMarker+" quote", false); err != nil {
		t.Fatalf("driver reply quote: %v", err)
	}
	if _, err := activeNode.WaitEvent(liveWaitTimeout, beforeQuote, func(ev bcnacceptance.AuditEvent) bool {
		if ev.Name != "channel.inbound.persisted" {
			return false
		}
		meta := nestedMap(ev.Payload, "metadata")
		notifies, ok := meta["notifies_runtime"].(bool)
		return ok && !notifies && strings.Contains(fmt.Sprint(meta["text"]), qMarker+" prestart original")
	}); err != nil {
		t.Fatalf("wait quoted backfill persisted: %v\n%s", err, activeNode.LogText())
	}
	waitPosted(answers(qMarker+" prestart original"), "")

	// 5. Long Markdown splitting.
	lMarker := randomMarker()
	if _, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": lMarker + " long"}); err != nil {
		t.Fatalf("driver send long: %v", err)
	}
	endMsg := waitPosted(answers("END "+lMarker), "")
	allChatMsgs, err := driver.messages(context.Background(), "chat", chatID)
	if err != nil {
		t.Fatalf("list chat messages: %v", err)
	}
	secRe := regexp.MustCompile(regexp.QuoteMeta(lMarker) + `-(\d{4})`)
	endRe := regexp.MustCompile(`END ` + regexp.QuoteMeta(lMarker) + ` (\d+)`)
	endMatch := endRe.FindStringSubmatch(renderedPost(endMsg))
	if endMatch == nil {
		t.Fatalf("END marker missing total count in %q", renderedPost(endMsg))
	}
	wantTotal, _ := strconv.Atoi(endMatch[1])
	var parts []string
	var sections []int
	for _, item := range allChatMsgs {
		if answers(lMarker)(item) {
			txt := renderedPost(item)
			parts = append(parts, txt)
			for _, sub := range secRe.FindAllStringSubmatch(txt, -1) {
				n, _ := strconv.Atoi(sub[1])
				sections = append(sections, n)
			}
		}
	}
	if len(parts) < 2 {
		t.Fatalf("expected >1 Lark post parts for long markdown, got %d", len(parts))
	}
	if len(sections) != wantTotal {
		t.Fatalf("expected %d sections across chunks, got %d", wantTotal, len(sections))
	}
	for i, n := range sections {
		if n != i+1 {
			t.Fatalf("section %d out of order: got %d", i+1, n)
		}
	}

	// 6. Outbound attachment (attachment.txt).
	aMarker := randomMarker()
	askedAttach, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": aMarker + " attach"})
	if err != nil {
		t.Fatalf("driver send attach: %v", err)
	}
	attached := waitPosted(sentAfter(askedAttach, "file"), "")
	gotAttach, err := driver.download(context.Background(), attached, "file")
	if err != nil {
		t.Fatalf("download outbound attachment: %v", err)
	}
	if !bytes.Equal(gotAttach, expectedAttachment) {
		t.Fatalf("outbound attachment content mismatch")
	}

	// 7a. Inbound post PNG image download + echo as image.
	eMarker := randomMarker()
	seed := make([]byte, 64)
	_, _ = rand.Read(seed)
	picture := seedPNG(seed)
	imgKey, err := driver.uploadImage(context.Background(), "echo.png", picture)
	if err != nil {
		t.Fatalf("driver uploadImage (png): %v", err)
	}
	askedEcho, err := driver.send(context.Background(), chatID, "post", map[string]any{
		"zh_cn": map[string]any{
			"title": "",
			"content": [][]map[string]any{
				{{"tag": "text", "text": eMarker + " echo"}},
				{{"tag": "img", "image_key": imgKey}},
			},
		},
	})
	if err != nil {
		t.Fatalf("driver send post png: %v", err)
	}
	echoed := waitPosted(sentAfter(askedEcho, "image"), "")
	gotImage, err := driver.download(context.Background(), echoed, "image")
	if err != nil {
		t.Fatalf("download echoed png: %v", err)
	}
	if !bytes.Equal(gotImage, picture) {
		t.Fatalf("echoed PNG bytes mismatch")
	}

	// 7b. Inbound post JPEG image download + echo (proves response-header MIME/suffix detection, not hardcoded .png).
	attDir := filepath.Join(wsDir, "attachments")
	existingAtts := map[string]bool{}
	if entries, err := os.ReadDir(attDir); err == nil {
		for _, entry := range entries {
			existingAtts[entry.Name()] = true
		}
	}
	jMarker := randomMarker()
	jpegSeed := make([]byte, 64)
	_, _ = rand.Read(jpegSeed)
	jpegPicture := seedJPEG(jpegSeed)
	jpegKey, err := driver.uploadImage(context.Background(), "echo.jpg", jpegPicture)
	if err != nil {
		t.Fatalf("driver uploadImage (jpeg): %v", err)
	}
	askedJpeg, err := driver.send(context.Background(), chatID, "post", map[string]any{
		"zh_cn": map[string]any{
			"title": "",
			"content": [][]map[string]any{
				{{"tag": "text", "text": jMarker + " echo"}},
				{{"tag": "img", "image_key": jpegKey}},
			},
		},
	})
	if err != nil {
		t.Fatalf("driver send post jpeg: %v", err)
	}
	echoedJpeg := waitPosted(sentAfter(askedJpeg, "image"), "")
	gotJpeg, err := driver.download(context.Background(), echoedJpeg, "image")
	if err != nil {
		t.Fatalf("download echoed jpeg: %v", err)
	}
	if gotType := http.DetectContentType(gotJpeg); gotType != "image/jpeg" {
		t.Fatalf("echoed JPEG content type = %q, want image/jpeg", gotType)
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(gotJpeg))
	if err != nil || cfg.Width != 32 || cfg.Height != 32 {
		t.Fatalf("echoed JPEG decode config = %+v, err = %v, want 32x32", cfg, err)
	}
	entries, err := os.ReadDir(attDir)
	if err != nil {
		t.Fatalf("read workspace attachments dir: %v", err)
	}
	sawJpegFile := false
	for _, entry := range entries {
		if existingAtts[entry.Name()] {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext == ".jpg" || ext == ".jpeg" {
			data, readErr := os.ReadFile(filepath.Join(attDir, entry.Name()))
			if readErr != nil {
				t.Fatalf("read materialized jpeg %s: %v", entry.Name(), readErr)
			}
			if http.DetectContentType(data) == "image/jpeg" {
				sawJpegFile = true
			}
		}
	}
	if !sawJpegFile {
		t.Fatalf("expected newly materialized JPEG attachment with .jpg/.jpeg suffix in %s", attDir)
	}

	// Note: interactive approval card button callbacks (card.action.trigger -> card update)
	// cannot be triggered via Feishu OpenAPI by a driver app and require manual button-click verification.

	// 8. Topic thread inherits approved group review.
	tMarker := randomMarker()
	rootMsg, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": tMarker + " root"})
	if err != nil {
		t.Fatalf("driver send topic root: %v", err)
	}
	topicAsked, err := driver.reply(context.Background(), fmt.Sprint(rootMsg["message_id"]), tMarker+" reply", true)
	if err != nil {
		t.Fatalf("driver reply in thread: %v", err)
	}
	topicID := fmt.Sprint(topicAsked["thread_id"])
	topicEv, err := activeNode.WaitEvent(liveWaitTimeout, 0, func(ev bcnacceptance.AuditEvent) bool {
		if ev.Name != "channel.inbound.persisted" {
			return false
		}
		corr := nestedMap(ev.Payload, "correlation")
		_, c, th, ok := parseProviderThread(fmt.Sprint(corr["provider_thread_id"]))
		return ok && c == chatID && th == topicID
	})
	if err != nil {
		t.Fatalf("wait topic persisted: %v\n%s", err, activeNode.LogText())
	}
	if meta := nestedMap(topicEv.Payload, "metadata"); fmt.Sprint(meta["review"]) != "approved" {
		t.Fatalf("topic review = %v, want approved", meta["review"])
	}
	waitPosted(answers(tMarker+" reply"), topicID)

	// 9. Drop live TLS sockets on Linux and verify automatic reconnect + message exchange.
	if runtime.GOOS == "linux" {
		if wait := 60*time.Second - time.Since(firstConnectedAt); wait > 0 {
			time.Sleep(wait)
		}
		beforeDrop := activeNode.EventCount()
		pidTag := fmt.Sprintf("pid=%d,", activeNode.PID())
		out, err := exec.Command("ss", "-Hntp").CombinedOutput()
		if err != nil {
			t.Fatalf("ss -Hntp: %v\n%s", err, string(out))
		}
		var endpoints [][2]string
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 5 && strings.Contains(line, pidTag) && strings.HasSuffix(fields[4], ":443") {
				endpoints = append(endpoints, [2]string{fields[3], fields[4]})
			}
		}
		if len(endpoints) == 0 {
			t.Fatalf("no :443 sockets found for %s\n%s", pidTag, string(out))
		}
		for _, ep := range endpoints {
			if kout, err := exec.Command("sudo", "-n", "ss", "-K", "src", ep[0], "dst", ep[1]).CombinedOutput(); err != nil {
				t.Fatalf("sudo -n ss -K %s -> %s: %v\n%s", ep[0], ep[1], err, string(kout))
			}
		}
		if _, err := activeNode.WaitEvent(reconnectWait, beforeDrop, func(ev bcnacceptance.AuditEvent) bool {
			return ev.Name == "channel.connection.connected"
		}); err != nil {
			t.Fatalf("wait reconnect channel.connection.connected: %v\n%s", err, activeNode.LogText())
		}
		sawFailure := false
		for _, ev := range activeNode.EventsSince(beforeDrop) {
			if ev.Name == "channel.connection.failed" {
				sawFailure = true
				if retryMs, _ := ev.Payload["retry_in_ms"].(float64); retryMs <= 0 {
					t.Fatalf("channel.connection.failed retry_in_ms = %v, want > 0", ev.Payload["retry_in_ms"])
				}
			}
		}
		if !sawFailure {
			t.Fatalf("expected channel.connection.failed before reconnect")
		}
		rMarker := randomMarker()
		rAsked, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": rMarker + " reply"})
		if err != nil {
			t.Fatalf("driver send post-reconnect: %v", err)
		}
		rAns := waitPosted(answers(rMarker+" reply"), "")
		if fmt.Sprint(rAns["parent_id"]) != fmt.Sprint(rAsked["message_id"]) {
			t.Fatalf("post-reconnect reply parent_id = %v, want %v", rAns["parent_id"], rAsked["message_id"])
		}
	} else {
		t.Logf("[INFO] skipping ss -K live socket drop on %s", runtime.GOOS)
	}

	// 10. Restart with direct app_secret option (no env var) and verify zero secret leaks.
	activeNode.DumpEventsToFile(filepath.Join(artDir, "audit-env.jsonl"))
	if err := activeNode.Stop(); err != nil {
		t.Fatalf("stop node-env: %v", err)
	}
	if strings.Contains(activeNode.LogText(), testedSecret) {
		t.Fatalf("app_secret leaked into node-env.log")
	}
	activeNode = nil

	if err := bcnacceptance.WriteChannelNodeConfig(homeDir, agentID, "Lark Test", "lark", map[string]any{
		"app_id":     testedID,
		"app_secret": testedSecret,
	}); err != nil {
		t.Fatalf("write direct-secret config: %v", err)
	}
	activeNode, err = bcnacceptance.StartBCNNode(bcnBin, homeDir, nil, filepath.Join(artDir, "node-direct.log"))
	if err != nil {
		t.Fatalf("start node-direct: %v", err)
	}
	if _, err := activeNode.WaitEvent(liveWaitTimeout, 0, func(ev bcnacceptance.AuditEvent) bool {
		return ev.Name == "channel.connection.connected"
	}); err != nil {
		t.Fatalf("wait direct channel.connection.connected: %v\n%s", err, activeNode.LogText())
	}

	dMarker := randomMarker()
	dAsked, err := driver.send(context.Background(), chatID, "text", map[string]any{"text": dMarker + " reply"})
	if err != nil {
		t.Fatalf("driver send direct: %v", err)
	}
	dAns := waitPosted(answers(dMarker+" reply"), "")
	if fmt.Sprint(dAns["parent_id"]) != fmt.Sprint(dAsked["message_id"]) {
		t.Fatalf("direct reply parent_id = %v, want %v", dAns["parent_id"], dAsked["message_id"])
	}
	if strings.Contains(activeNode.LogText(), testedSecret) {
		t.Fatalf("app_secret leaked into node-direct.log")
	}
}
