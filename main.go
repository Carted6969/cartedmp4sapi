package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	baseUpstream = "https://oneforalldownloader.com"
	ua           = "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
)

var (
	ytRe       = regexp.MustCompile(`(?:youtube\.com/(?:watch\?(?:.*&)?v=|shorts/|embed/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})`)
	idRe       = regexp.MustCompile(`^[a-zA-Z0-9_-]{11}$`)
	safeNameRe = regexp.MustCompile(`[^a-zA-Z0-9._\- ()]+`)
	extRe      = regexp.MustCompile(`\.[^.]+$`)

	sharedTransport = &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
		ForceAttemptHTTP2:   true,
	}

	dlTransport = &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		DisableCompression:    true,
	}

	dlClient = &http.Client{Transport: dlTransport}

	bufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 131072) // 128 KB stream buffer
			return &b
		},
	}

	// OneForAllDownloader keeps files ~15 min; cache verified links for 10 min
	resultCache = newTTLCache[map[string]any](256, 10*time.Minute)
)

type cacheEntry[V any] struct {
	val V
	exp time.Time
}

type ttlCache[V any] struct {
	mu      sync.Mutex
	data    map[string]cacheEntry[V]
	maxsize int
	ttl     time.Duration
}

func newTTLCache[V any](maxsize int, ttl time.Duration) *ttlCache[V] {
	return &ttlCache[V]{data: make(map[string]cacheEntry[V], maxsize), maxsize: maxsize, ttl: ttl}
}

func (c *ttlCache[V]) Get(key string) (V, bool) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.data[key]
	if !ok || !now.Before(e.exp) {
		if ok {
			delete(c.data, key)
		}
		var zero V
		return zero, false
	}
	return e.val, true
}

func (c *ttlCache[V]) Set(key string, val V) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.data[key]; !exists && len(c.data) >= c.maxsize {
		var oldestKey string
		var oldestExp time.Time
		first := true
		for k, v := range c.data {
			if !now.Before(v.exp) {
				delete(c.data, k)
				continue
			}
			if first || v.exp.Before(oldestExp) {
				oldestKey, oldestExp, first = k, v.exp, false
			}
		}
		if len(c.data) >= c.maxsize && !first {
			delete(c.data, oldestKey)
		}
	}
	c.data[key] = cacheEntry[V]{val: val, exp: now.Add(c.ttl)}
}

func newJobClient() *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{Transport: sharedTransport, Jar: jar}
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func tsNow() string { return strconv.FormatInt(time.Now().UnixMilli(), 10) }

func asStr(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	case float64:
		return strconv.FormatFloat(s, 'f', -1, 64)
	case int:
		return strconv.Itoa(s)
	case bool:
		return strconv.FormatBool(s)
	default:
		return fmt.Sprint(v)
	}
}

func cloneMap(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src)+1)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func requestBaseURL(r *http.Request) string {
	proto := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0])
	if proto == "" {
		if r.TLS != nil {
			proto = "https"
		} else {
			proto = "http"
		}
	}
	host := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Host"), ",")[0])
	if host == "" {
		host = r.Host
	}
	return proto + "://" + strings.TrimRight(host, "/")
}

func parseTarget(raw string) (ytID, targetURL string, isYT bool) {
	raw = strings.TrimSpace(raw)
	if m := ytRe.FindStringSubmatch(raw); len(m) == 2 {
		return m[1], "https://www.youtube.com/watch?v=" + m[1], true
	}
	if idRe.MatchString(raw) {
		return raw, "https://www.youtube.com/watch?v=" + raw, true
	}
	return "", raw, false
}

func makeProxyURL(base, serverPath string) string {
	return base + "/proxy?target=" + url.QueryEscape(serverPath)
}

func encodePathKeepSlash(rel string) string {
	parts := strings.Split(rel, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

func setCommonHeaders(req *http.Request, accept, contentType string) {
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Origin", baseUpstream)
	req.Header.Set("Referer", baseUpstream+"/")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Dest", "empty")
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func pickVideoQuality(preview map[string]any, requestedQ string) string {
	rawFmts, _ := preview["formats"].([]any)
	seen := make(map[int]struct{})
	heights := make([]int, 0, len(rawFmts))
	for _, f := range rawFmts {
		fm, ok := f.(map[string]any)
		if !ok {
			continue
		}
		if h, err := strconv.Atoi(strings.TrimSpace(asStr(fm["height"]))); err == nil && h > 0 {
			if _, exists := seen[h]; !exists {
				seen[h] = struct{}{}
				heights = append(heights, h)
			}
		}
	}
	if len(heights) == 0 {
		if requestedQ != "" {
			return requestedQ
		}
		return "1080"
	}
	sort.Ints(heights)
	if rq, err := strconv.Atoi(requestedQ); err == nil && rq > 0 {
		if _, ok := seen[rq]; ok {
			return strconv.Itoa(rq)
		}
		best := 0
		for _, h := range heights {
			if h <= rq {
				best = h
			}
		}
		if best > 0 {
			return strconv.Itoa(best)
		}
	}
	for _, pref := range []int{1080, 720, 480, 360} {
		if _, ok := seen[pref]; ok {
			return strconv.Itoa(pref)
		}
	}
	return strconv.Itoa(heights[len(heights)-1])
}

func isDownloadValid(ctx context.Context, client *http.Client, targetURL string) bool {
	if client == nil {
		client = dlClient
	}
	reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", baseUpstream+"/")
	req.Header.Set("Range", "bytes=0-15")

	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return false
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "text/html") || strings.HasPrefix(ct, "application/json") {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64))
	return true
}

func resolveDownloadURL(ctx context.Context, client *http.Client, item map[string]any, fmtName string) string {
	for _, key := range []string{"download_url", "file_url", "download_link", "direct_url", "public_url"} {
		v := strings.TrimSpace(asStr(item[key]))
		if v == "" {
			continue
		}
		if strings.HasPrefix(v, "/") {
			v = baseUpstream + v
		}
		if strings.HasPrefix(v, "http") && strings.Contains(v, "oneforalldownloader.com") {
			return v
		}
	}

	filename := strings.TrimSpace(asStr(item["filename"]))
	if filename == "" {
		return ""
	}
	for _, prefix := range []string{"/downloads/", "downloads/", "/"} {
		filename = strings.TrimPrefix(filename, prefix)
	}
	folder := strings.Trim(strings.TrimSpace(asStr(item["folder"])), "/")
	rel := filename
	if folder != "" {
		rel = folder + "/" + filename
	}
	enc := encodePathKeepSlash(rel)

	prefixes := []string{"download", "audio_download"}
	if fmtName == "mp3" {
		prefixes = []string{"audio_download", "download"}
	}
	candidates := []string{
		baseUpstream + "/" + prefixes[0] + "/" + enc,
		baseUpstream + "/" + prefixes[1] + "/" + enc,
	}

	// Probe both paths in parallel; return first valid hit immediately
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type res struct {
		idx int
		ok  bool
	}
	ch := make(chan res, len(candidates))
	for i, c := range candidates {
		go func(idx int, u string) {
			ch <- res{idx: idx, ok: isDownloadValid(probeCtx, client, u)}
		}(i, c)
	}
	for range candidates {
		r := <-ch
		if r.ok {
			cancel()
			return candidates[r.idx]
		}
	}
	return candidates[0]
}

func sioConnect(ctx context.Context, client *http.Client, maxTries int) (string, error) {
	var lastErr error = fmt.Errorf("Socket.IO handshake failed")
	backoff := 400 * time.Millisecond

	for attempt := 0; attempt < maxTries && ctx.Err() == nil; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		u := fmt.Sprintf("%s/socket.io/?EIO=4&transport=polling&t=%s", baseUpstream, tsNow())
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
		if err != nil {
			cancel()
			return "", err
		}
		setCommonHeaders(req, "*/*", "")

		resp, err := client.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			if !sleepCtx(ctx, backoff) {
				break
			}
			backoff = min(backoff*2, 3*time.Second)
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		cancel()

		txt := string(body)
		if resp.StatusCode == http.StatusOK && strings.HasPrefix(txt, "0") {
			var hs struct {
				SID string `json:"sid"`
			}
			if err := json.Unmarshal([]byte(txt[1:]), &hs); err == nil && hs.SID != "" {
				cCtx, cCancel := context.WithTimeout(ctx, 8*time.Second)
				u2 := fmt.Sprintf("%s/socket.io/?EIO=4&transport=polling&t=%s&sid=%s", baseUpstream, tsNow(), url.QueryEscape(hs.SID))
				req2, _ := http.NewRequestWithContext(cCtx, http.MethodPost, u2, strings.NewReader("40"))
				setCommonHeaders(req2, "*/*", "text/plain;charset=UTF-8")
				resp2, err2 := client.Do(req2)
				if err2 == nil {
					_, _ = io.Copy(io.Discard, resp2.Body)
					resp2.Body.Close()
					cCancel()
					if resp2.StatusCode == http.StatusOK {
						return hs.SID, nil
					}
					lastErr = fmt.Errorf("Socket.IO connect status %d", resp2.StatusCode)
				} else {
					cCancel()
					lastErr = err2
				}
			}
		} else {
			lastErr = fmt.Errorf("Socket.IO handshake status %d", resp.StatusCode)
		}

		if !sleepCtx(ctx, backoff) {
			break
		}
		backoff = min(backoff*2, 3*time.Second)
	}
	return "", lastErr
}

func sioEmit(ctx context.Context, client *http.Client, sid, eventName string, payload any) bool {
	var arr []any
	if payload == nil {
		arr = []any{eventName}
	} else {
		arr = []any{eventName, payload}
	}
	b, err := json.Marshal(arr)
	if err != nil {
		return false
	}
	reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/socket.io/?EIO=4&transport=polling&t=%s&sid=%s", baseUpstream, tsNow(), url.QueryEscape(sid))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u, bytes.NewReader(append([]byte("42"), b...)))
	if err != nil {
		return false
	}
	setCommonHeaders(req, "*/*", "text/plain;charset=UTF-8")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func sioPong(ctx context.Context, client *http.Client, sid string) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/socket.io/?EIO=4&transport=polling&t=%s&sid=%s", baseUpstream, tsNow(), url.QueryEscape(sid))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u, strings.NewReader("3"))
	if err != nil {
		return
	}
	setCommonHeaders(req, "*/*", "text/plain;charset=UTF-8")
	if resp, err := client.Do(req); err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func isMatch(item map[string]any, targetUUID, ytID, targetURL string) bool {
	if item == nil {
		return false
	}
	if targetUUID != "" && asStr(item["uuid"]) == targetUUID {
		return true
	}
	if ytID != "" {
		if strings.Contains(asStr(item["media_key"]), ytID) || strings.Contains(asStr(item["url"]), ytID) {
			return true
		}
	} else if targetURL != "" && strings.TrimSpace(asStr(item["url"])) == targetURL {
		return true
	}
	return false
}

func findMatch(obj any, targetUUID, ytID, targetURL string) map[string]any {
	switch t := obj.(type) {
	case map[string]any:
		if isMatch(t, targetUUID, ytID, targetURL) {
			return t
		}
		for _, v := range t {
			if m, ok := v.(map[string]any); ok && isMatch(m, targetUUID, ytID, targetURL) {
				return m
			}
		}
	case []any:
		for _, v := range t {
			if m, ok := v.(map[string]any); ok && isMatch(m, targetUUID, ytID, targetURL) {
				return m
			}
		}
	}
	return nil
}

func hasDownloadInfo(item map[string]any) bool {
	return asStr(item["filename"]) != "" || asStr(item["download_url"]) != "" || asStr(item["file_url"]) != ""
}

func waitForJob(ctx context.Context, client *http.Client, sid, targetUUID, ytID, targetURL string) (map[string]any, string) {
	var lastItem map[string]any
	activeUUID := targetUUID
	backoff := 500 * time.Millisecond

	reconnect := func() bool {
		if !sleepCtx(ctx, backoff) {
			return false
		}
		backoff = min(backoff*2, 4*time.Second)
		newSID, err := sioConnect(ctx, client, 2)
		if err != nil {
			return false
		}
		sid = newSID
		sioEmit(ctx, client, sid, "subscribe", map[string]string{"uuid": activeUUID})
		sioEmit(ctx, client, sid, "resync", nil)
		return true
	}

	for ctx.Err() == nil {
		reqCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
		u := fmt.Sprintf("%s/socket.io/?EIO=4&transport=polling&t=%s&sid=%s", baseUpstream, tsNow(), url.QueryEscape(sid))
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
		if err != nil {
			cancel()
			return nil, err.Error()
		}
		setCommonHeaders(req, "*/*", "")

		resp, err := client.Do(req)
		if err != nil {
			cancel()
			if ctx.Err() != nil {
				break
			}
			reconnect()
			continue
		}

		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		cancel()

		if resp.StatusCode == http.StatusTooManyRequests {
			backoff = max(backoff, 2*time.Second)
			reconnect()
			continue
		}
		if resp.StatusCode != http.StatusOK {
			reconnect()
			continue
		}
		backoff = 500 * time.Millisecond

		for _, rawPkt := range strings.Split(string(body), "\x1e") {
			pkt := strings.TrimSpace(rawPkt)
			if pkt == "" || pkt == "6" {
				continue
			}
			if pkt == "2" {
				go sioPong(ctx, client, sid)
				continue
			}
			if !strings.HasPrefix(pkt, "42") {
				continue
			}

			var arr []any
			if err := json.Unmarshal([]byte(pkt[2:]), &arr); err != nil || len(arr) == 0 {
				continue
			}
			evName := strings.ToLower(asStr(arr[0]))
			var evVal any
			if len(arr) > 1 {
				evVal = arr[1]
				if s, ok := evVal.(string); ok {
					var parsed any
					if json.Unmarshal([]byte(s), &parsed) == nil {
						evVal = parsed
					}
				}
			}

			evMap, isMap := evVal.(map[string]any)
			if (evName == "all" || evName == "done") && isMap {
				donePool := evMap["done"]
				if donePool == nil {
					donePool = evMap
				}
				if m := findMatch(donePool, activeUUID, ytID, targetURL); m != nil && hasDownloadInfo(m) {
					return m, ""
				}
				if qm := findMatch(evMap["queue"], activeUUID, ytID, targetURL); qm != nil {
					lastItem = qm
				}
				continue
			}

			if !isMap || !isMatch(evMap, activeUUID, ytID, targetURL) {
				continue
			}

			if evUUID := asStr(evMap["uuid"]); evUUID != "" && evUUID != activeUUID {
				activeUUID = evUUID
				go sioEmit(ctx, client, sid, "subscribe", map[string]string{"uuid": activeUUID})
			}

			lastItem = evMap
			status := strings.ToLower(asStr(evMap["status"]))
			errMsg := strings.TrimSpace(asStr(evMap["error"]))

			if errMsg != "" || evName == "error" || evName == "canceled" ||
				status == "error" || status == "failed" || status == "canceled" {
				if errMsg == "" {
					errMsg = strings.TrimSpace(asStr(evMap["msg"]))
				}
				if errMsg == "" {
					errMsg = fmt.Sprintf("Job %s", status)
				}
				return nil, errMsg
			}

			if evName == "completed" || status == "finished" || status == "completed" || status == "done" {
				if hasDownloadInfo(evMap) {
					return evMap, ""
				}
			}
		}
	}

	if lastItem != nil {
		st := asStr(lastItem["status"])
		if st == "" {
			st = "queued"
		}
		extra := ""
		if p := asStr(lastItem["percent"]); p != "" {
			extra = fmt.Sprintf(" (%s%%)", p)
		}
		return nil, fmt.Sprintf("Timed out waiting for conversion (last status: %s%s)", st, extra)
	}
	return nil, "Timed out waiting for oneforalldownloader.com"
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, payload any, timeout time.Duration) (int, map[string]any, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseUpstream+endpoint, bytes.NewReader(b))
	if err != nil {
		return 0, nil, err
	}
	setCommonHeaders(req, "application/json, text/plain, */*", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if readErr != nil {
		return resp.StatusCode, nil, readErr
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out, nil
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "backend": "oneforalldownloader-go"})
}

func pingHandler(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()
	reqCtx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/socket.io/?EIO=4&transport=polling&t=%s", baseUpstream, tsNow())
	req, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
	setCommonHeaders(req, "*/*", "")
	resp, err := dlClient.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"ok":    false,
			"ms":    time.Since(t0).Milliseconds(),
			"error": err.Error(),
		})
		return
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
	resp.Body.Close()
	code := http.StatusBadGateway
	if resp.StatusCode == http.StatusOK {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{
		"ok":      resp.StatusCode == http.StatusOK,
		"status":  resp.StatusCode,
		"ms":      time.Since(t0).Milliseconds(),
		"preview": string(raw[:min(len(raw), 120)]),
	})
}

func proxyHandler(w http.ResponseWriter, r *http.Request) {
	target := strings.TrimSpace(r.URL.Query().Get("target"))
	if target == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "Missing target"})
		return
	}
	parsed, err := url.Parse(target)
	if err != nil {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "Invalid host"})
		return
	}
	host := strings.ToLower(parsed.Hostname())
	if (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		!(host == "oneforalldownloader.com" || strings.HasSuffix(host, ".oneforalldownloader.com")) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "Invalid host"})
		return
	}

	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, target, nil)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Referer", baseUpstream+"/")
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := dlClient.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": "Upstream rejected download", "status": resp.StatusCode})
		return
	}

	ct := resp.Header.Get("Content-Type")
	ctLow := strings.ToLower(ct)
	if strings.HasPrefix(ctLow, "text/html") || strings.HasPrefix(ctLow, "application/json") {
		preview, _ := io.ReadAll(io.LimitReader(resp.Body, 250))
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error":         "Upstream returned an expired or invalid file",
			"content_type":  ctLow,
			"upstream_body": string(preview),
		})
		return
	}

	rawName := "download.mp4"
	if idx := strings.LastIndex(parsed.Path, "/"); idx >= 0 && idx+1 < len(parsed.Path) {
		if unesc, err := url.PathUnescape(parsed.Path[idx+1:]); err == nil && unesc != "" {
			rawName = unesc
		}
	}
	safeName := strings.TrimSpace(safeNameRe.ReplaceAllString(rawName, "_"))
	if safeName == "" {
		safeName = "download.mp4"
	}
	if ct == "" {
		ct = "application/octet-stream"
	}

	w.Header().Set("Content-Type", ct)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, safeName))
	w.Header().Set("Cache-Control", "private, max-age=600")
	if cl := strings.TrimSpace(resp.Header.Get("Content-Length")); cl != "" {
		w.Header().Set("Content-Length", cl)
	}
	w.WriteHeader(http.StatusOK)

	bufPtr := bufPool.Get().(*[]byte)
	defer bufPool.Put(bufPtr)
	_, _ = io.CopyBuffer(w, resp.Body, *bufPtr)
}

func downloadHandler(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	rawURL := strings.TrimSpace(q.Get("url"))
	if rawURL == "" {
		rawURL = strings.TrimSpace(q.Get("youtube_id"))
	}
	if rawURL == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "Missing url"})
		return
	}

	base := requestBaseURL(r)
	ytID, targetURL, isYT := parseTarget(rawURL)
	fmtName := strings.ToLower(strings.TrimSpace(q.Get("format")))
	if fmtName != "mp3" {
		fmtName = "mp4"
	}
	reqQ := strings.TrimSpace(q.Get("quality"))

	// Default 180s budget (fits inside Vercel Hobby's 300s Fluid Compute max)
	budgetSec := 180.0
	if tStr := strings.TrimSpace(q.Get("timeout")); tStr != "" {
		if v, err := strconv.ParseFloat(tStr, 64); err == nil {
			budgetSec = min(240.0, max(15.0, v))
		}
	}
	jobCtx, cancel := context.WithTimeout(r.Context(), time.Duration(budgetSec*float64(time.Second)))
	defer cancel()

	usedQ := "1080"
	addFormat := "mp4"
	if fmtName == "mp3" {
		addFormat = "mp3"
		usedQ = "192"
		switch reqQ {
		case "64", "128", "192", "256", "320":
			usedQ = reqQ
		}
	} else if _, err := strconv.Atoi(reqQ); err == nil && reqQ != "" {
		usedQ = reqQ
	}

	cacheID := targetURL
	if ytID != "" {
		cacheID = ytID
	}
	cacheKey := fmt.Sprintf("%s:%s:%s", cacheID, fmtName, usedQ)

	if hit, ok := resultCache.Get(cacheKey); ok {
		if sp := asStr(hit["server_path"]); sp != "" && isDownloadValid(jobCtx, dlClient, sp) {
			data := cloneMap(hit)
			data["proxy_url"] = makeProxyURL(base, sp)
			writeJSON(w, http.StatusOK, map[string]any{"success": true, "cached": true, "data": data})
			return
		}
	}

	client := newJobClient()
	step := "socket_connect"

	sid, err := sioConnect(jobCtx, client, 3)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "step": step, "error": err.Error()})
		return
	}

	step = "add_direct"
	jobUUID := newUUID()
	title := "video"
	if ytID != "" {
		title = ytID
	}
	sioEmit(jobCtx, client, sid, "subscribe", map[string]string{"uuid": jobUUID})

	addPayload := map[string]any{
		"url":                  targetURL,
		"quality":              usedQ,
		"format":               addFormat,
		"folder":               "",
		"custom_name_prefix":   "",
		"playlist_strict_mode": false,
		"playlist_item_limit":  100,
		"uuid":                 jobUUID,
	}

	status, addRes, err := postJSON(jobCtx, client, "/add", addPayload, 25*time.Second)
	needPreview := err != nil || status != http.StatusOK || asStr(addRes["status"]) != "ok"

	if needPreview {
		step = "preview"
		pStatus, preview, pErr := postJSON(jobCtx, client, "/preview", map[string]any{
			"url":                 targetURL,
			"playlist_item_limit": 100,
		}, 45*time.Second)
		if pErr != nil || pStatus != http.StatusOK || preview == nil {
			msg := fmt.Sprintf("HTTP %d from /preview", pStatus)
			if pErr != nil {
				msg = pErr.Error()
			}
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "step": step, "error": msg})
			return
		}
		if u := strings.TrimSpace(asStr(preview["uuid"])); u != "" {
			jobUUID = u
		}
		if t := strings.TrimSpace(asStr(preview["title"])); t != "" {
			title = t
		}
		if fmtName != "mp3" {
			addFormat = "any"
			if avail, ok := preview["available_video_formats"].([]any); ok {
				for _, x := range avail {
					if strings.EqualFold(asStr(x), "mp4") {
						addFormat = "mp4"
						break
					}
				}
			}
			usedQ = pickVideoQuality(preview, usedQ)
		}

		step = "add"
		sioEmit(jobCtx, client, sid, "subscribe", map[string]string{"uuid": jobUUID})
		addPayload["quality"] = usedQ
		addPayload["format"] = addFormat
		addPayload["uuid"] = jobUUID
		addPayload["preview_info"] = preview

		aStatus, aRes, aErr := postJSON(jobCtx, client, "/add", addPayload, 25*time.Second)
		if aErr != nil || aStatus != http.StatusOK || asStr(aRes["status"]) != "ok" {
			msg := "Failed to queue download"
			if aErr != nil {
				msg = aErr.Error()
			}
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "step": step, "error": msg, "details": aRes})
			return
		}
	}

	sioEmit(jobCtx, client, sid, "subscribe", map[string]string{"uuid": jobUUID})

	step = "wait_complete"
	doneItem, waitErr := waitForJob(jobCtx, client, sid, jobUUID, ytID, targetURL)
	if waitErr != "" || doneItem == nil {
		if waitErr == "" {
			waitErr = "Conversion failed"
		}
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "step": step, "error": waitErr})
		return
	}

	dlURL := resolveDownloadURL(jobCtx, client, doneItem, fmtName)
	if dlURL == "" {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"success": false,
			"step":    "resolve_url",
			"error":   "Download completed without a file URL",
			"details": doneItem,
		})
		return
	}

	if t := strings.TrimSpace(asStr(doneItem["title"])); t != "" {
		title = t
	} else if fn := strings.TrimSpace(asStr(doneItem["filename"])); fn != "" && (title == "video" || title == ytID) {
		title = strings.TrimSpace(strings.ReplaceAll(extRe.ReplaceAllString(fn, ""), "_", " "))
	}

	resultData := map[string]any{
		"title":       title,
		"filename":    asStr(doneItem["filename"]),
		"server_path": dlURL,
		"quality":     usedQ,
		"youtube_id":  nil,
	}
	if isYT {
		resultData["youtube_id"] = ytID
	}

	resultCache.Set(cacheKey, cloneMap(resultData))
	out := cloneMap(resultData)
	out["proxy_url"] = makeProxyURL(base, dlURL)

	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"cached":  false,
		"data":    out,
	})
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "Not found"})
			return
		}
		healthHandler(w, r)
	})
	mux.HandleFunc("/ping", pingHandler)
	mux.HandleFunc("/proxy", proxyHandler)
	mux.HandleFunc("/download", downloadHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	log.Fatal(srv.ListenAndServe())
}
