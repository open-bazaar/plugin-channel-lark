package lark_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/open-bazaar/test-bazaar-plugin/pkg/bcnacceptance"
	"github.com/open-bazaar/test-bazaar-plugin/pkg/channeltest"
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

func renderedPost(item map[string]any) string {
	bodyMap, _ := item["body"].(map[string]any)
	rawContent, _ := bodyMap["content"].(string)
	var post struct {
		Text    string `json:"text"`
		Content [][]struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(rawContent), &post); err != nil {
		return rawContent
	}
	if fmt.Sprint(item["msg_type"]) == "text" {
		return post.Text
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
	channeltest.Run(t, "acceptance.json", func(t *testing.T) channeltest.Driver {
		v := channeltest.RequireEnv(t, "LARK_TEST_APP_ID", "LARK_TEST_APP_SECRET", "LARK_DRIVER_APP_ID", "LARK_DRIVER_APP_SECRET", "LARK_TEST_CHAT_ID")
		a := newLarkApp(v[2], v[3])
		testedID, chatID := v[0], v[4]
		root := channeltest.Target{
			ID:              "chat:" + chatID,
			ConversationKey: fmt.Sprintf(`["feishu", %q, "0"]`, chatID),
		}
		normalize := func(item map[string]any) channeltest.Message {
			m := channeltest.Message{ID: fmt.Sprint(item["message_id"]), Text: renderedPost(item), ReplyTo: fmt.Sprint(item["parent_id"]), FromTested: fmt.Sprint(nestedMap(item, "sender")["id"]) == testedID, Receipt: item}
			kind := fmt.Sprint(item["msg_type"])
			if kind == "image" || kind == "file" {
				m.Attachments = []channeltest.Attachment{{Kind: kind, Receipt: item}}
			}
			if kind == "interactive" {
				m.Card = true
				m.Text = fmt.Sprint(nestedMap(item, "body")["content"])
			}
			return m
		}
		d := channeltest.Driver{Name: "lark", Secret: v[1], SecretOption: "app_secret", SecretEnv: "LARK_TEST_APP_SECRET", Options: map[string]any{"app_id": testedID}, Root: root}
		d.MatchesThread = func(target channeltest.Target, provider string) bool {
			_, c, th, ok := parseProviderThread(provider)
			return ok && c == chatID && ((target.ID == root.ID && th == "0") || target.ID == "thread:"+th)
		}
		d.Send = func(ctx context.Context, target channeltest.Target, out channeltest.Outgoing) (channeltest.Message, error) {
			var item map[string]any
			var err error
			if out.File != nil {
				key, e := a.uploadImage(ctx, out.File.Name, out.File.Data)
				if e != nil {
					return channeltest.Message{}, e
				}
				item, err = a.send(ctx, chatID, "post", map[string]any{"zh_cn": map[string]any{"title": "", "content": [][]map[string]any{{{"tag": "text", "text": out.Text}}, {{"tag": "img", "image_key": key}}}}})
			} else if out.ReplyTo != "" {
				item, err = a.reply(ctx, out.ReplyTo, out.Text, strings.HasPrefix(target.ID, "thread:"))
			} else if strings.HasPrefix(target.ID, "thread:") {
				// Lark's reply API addresses a message, not a thread ID.
				item, err = a.reply(ctx, target.ProviderThread, out.Text, true)
			} else {
				item, err = a.send(ctx, chatID, "text", map[string]any{"text": out.Text})
			}
			if err != nil {
				return channeltest.Message{}, err
			}
			return normalize(item), nil
		}
		d.Messages = func(ctx context.Context, target channeltest.Target) ([]channeltest.Message, error) {
			kind, id, _ := strings.Cut(target.ID, ":")
			items, err := a.messages(ctx, kind, id)
			if err != nil {
				return nil, err
			}
			out := make([]channeltest.Message, 0, len(items))
			for _, item := range items {
				out = append(out, normalize(item))
			}
			return out, nil
		}
		d.Download = func(ctx context.Context, att channeltest.Attachment) ([]byte, error) {
			return a.download(ctx, att.Receipt.(map[string]any), att.Kind)
		}
		d.CreateTopic = func(ctx context.Context, text string) (channeltest.Target, error) {
			root, err := a.send(ctx, chatID, "text", map[string]any{"text": text})
			if err != nil {
				return channeltest.Target{}, err
			}
			mid := fmt.Sprint(root["message_id"])
			reply, err := a.reply(ctx, mid, text+" topic", true)
			if err != nil {
				return channeltest.Target{}, err
			}
			threadID := fmt.Sprint(reply["thread_id"])
			return channeltest.Target{
				ID:              "thread:" + threadID,
				ProviderThread:  mid,
				ConversationKey: fmt.Sprintf(`["feishu", %q, %q]`, chatID, threadID),
			}, nil
		}
		d.Interrupt = func(ctx context.Context, n *bcnacceptance.RunningBCN) (func(), error) {
			if runtime.GOOS != "linux" {
				return nil, fmt.Errorf("Lark socket interruption requires Linux")
			}
			// Lark needs the connection to survive its first reconnect-counter reset.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(60 * time.Second):
			}
			output, err := exec.CommandContext(ctx, "ss", "-Hntp").CombinedOutput()
			if err != nil {
				return nil, err
			}
			found := false
			for _, line := range strings.Split(string(output), "\n") {
				fields := strings.Fields(line)
				if len(fields) >= 5 && strings.Contains(line, fmt.Sprintf("pid=%d,", n.PID())) && strings.HasSuffix(fields[4], ":443") {
					found = true
					if out, err := exec.CommandContext(ctx, "sudo", "-n", "ss", "-K", "src", fields[3], "dst", fields[4]).CombinedOutput(); err != nil {
						return nil, fmt.Errorf("socket interruption: %w: %s", err, out)
					}
				}
			}
			if !found {
				return nil, fmt.Errorf("no live TLS sockets for BCN")
			}
			return nil, nil
		}
		return d
	})
}
