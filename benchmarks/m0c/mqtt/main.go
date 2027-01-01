// M0.1c matched real-broker pilot client for pinned Mosquitto.
//
// This Go helper uses the pinned official Eclipse Paho MQTT client from the
// AlexandrShapkin/message-broker-benchmark lock (paho.mqtt.golang v1.5.1) and
// emits the same M0.1b raw journals and session journals as the Rust testkit
// client. It never synthesizes broker delivery; every receipt comes from a real
// MQTT subscription over loopback TCP.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const (
	kindPing    = 0x10
	kindPong    = 0x11
	kindStop    = 0x12
	kindStopAck = 0x13
	maxFrame    = 1048576
	clockSyncN  = 5
)

type workloadConfig struct {
	Seed                 uint64 `json:"seed"`
	Messages             int    `json:"messages"`
	Recipients           int    `json:"recipients"`
	PayloadBytes         int    `json:"payload_bytes"`
	Rate                 uint64 `json:"rate"`
	IntervalNS           uint64 `json:"interval_ns"`
	FirstT0NS            uint64 `json:"first_t0_ns"`
	Publishers           int    `json:"publishers"`
	MaxGeneratorLateness uint64 `json:"max_generator_lateness_ns"`
	MaxDeliveryLatencyNS uint64 `json:"max_delivery_latency_ns"`
}

type plannedMessage struct {
	ID           uint64 `json:"id"`
	Publisher    int    `json:"publisher"`
	Recipients   []int  `json:"recipients"`
	Digest       string `json:"digest"`
	PayloadBytes int    `json:"payload_bytes"`
	T0NS         uint64 `json:"t0_ns"`
}

type plan struct {
	Config     workloadConfig
	PlanDigest string
	Messages   []plannedMessage
}

func rotl64(v uint64, shift uint) uint64 {
	return (v << shift) | (v >> (64 - shift))
}

func nextRandom(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	value := *state
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func payload(seed uint64, id uint64, publisher int, size int) []byte {
	if size < 20 {
		panic("payload too small")
	}
	out := make([]byte, size)
	copy(out[:4], []byte("RQT1"))
	binary.BigEndian.PutUint64(out[4:12], id)
	binary.BigEndian.PutUint64(out[12:20], uint64(publisher))
	state := seed ^ rotl64(id, 17) ^ rotl64(uint64(publisher), 41)
	offset := 20
	for offset < size {
		word := nextRandom(&state)
		var bytes [8]byte
		binary.BigEndian.PutUint64(bytes[:], word)
		take := 8
		if size-offset < take {
			take = size - offset
		}
		copy(out[offset:offset+take], bytes[:take])
		offset += take
	}
	return out
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func payloadIdentity(data []byte) (uint64, int, bool) {
	if len(data) < 20 || string(data[:4]) != "RQT1" {
		return 0, 0, false
	}
	id := binary.BigEndian.Uint64(data[4:12])
	publisher := binary.BigEndian.Uint64(data[12:20])
	if publisher > uint64(^uint(0)) {
		return 0, 0, false
	}
	return id, int(publisher), true
}

func intervalForRate(rate uint64) (uint64, error) {
	if rate == 0 || rate > 10_000_000 {
		return 0, fmt.Errorf("rate must be 1..=10,000,000")
	}
	interval := uint64(1_000_000_000) / rate
	if interval == 0 {
		interval = 1
	}
	return interval, nil
}

func validateConfig(c *workloadConfig) error {
	if c.Messages < 1 || c.Messages > 1_000_000 {
		return errors.New("messages must be 1..=1,000,000")
	}
	if c.Recipients < 1 || c.Recipients > 4096 {
		return errors.New("recipients must be 1..=4096")
	}
	if int64(c.Messages)*int64(c.Recipients) > 5_000_000 {
		return errors.New("message*recipient slots exceed 5,000,000")
	}
	if c.PayloadBytes < 20 || c.PayloadBytes > 65_536 {
		return errors.New("payload_bytes must be 20..=65536")
	}
	if c.Publishers < 1 || c.Publishers > 1000 {
		return errors.New("publishers must be 1..=1000")
	}
	if c.Rate < 1 || c.Rate > 10_000_000 {
		return errors.New("rate must be 1..=10,000,000")
	}
	if c.IntervalNS == 0 {
		return errors.New("interval_ns must be positive")
	}
	if c.MaxGeneratorLateness == 0 || c.MaxDeliveryLatencyNS == 0 {
		return errors.New("timing bounds must be positive")
	}
	return nil
}

func buildPlan(c workloadConfig) (*plan, error) {
	if err := validateConfig(&c); err != nil {
		return nil, err
	}
	recipients := make([]int, c.Recipients)
	for i := range recipients {
		recipients[i] = i
	}
	messages := make([]plannedMessage, c.Messages)
	var canonical strings.Builder
	for index := 0; index < c.Messages; index++ {
		ident := uint64(index)
		publisher := index % c.Publishers
		body := payload(c.Seed, ident, publisher, c.PayloadBytes)
		t0 := c.FirstT0NS + uint64(index)*c.IntervalNS
		rec := make([]int, len(recipients))
		copy(rec, recipients)
		messages[index] = plannedMessage{
			ID: ident, Publisher: publisher, Recipients: rec,
			Digest: digest(body), PayloadBytes: c.PayloadBytes, T0NS: t0,
		}
		recText := make([]string, len(rec))
		for i, value := range rec {
			recText[i] = strconv.Itoa(value)
		}
		canonical.WriteString(strconv.FormatUint(ident, 10))
		canonical.WriteString("|")
		canonical.WriteString(strconv.Itoa(publisher))
		canonical.WriteString("|")
		canonical.WriteString(strings.Join(recText, ","))
		canonical.WriteString("|")
		canonical.WriteString(messages[index].Digest)
		canonical.WriteString("|")
		canonical.WriteString(strconv.Itoa(c.PayloadBytes))
		canonical.WriteString("|")
		canonical.WriteString(strconv.FormatUint(t0, 10))
		canonical.WriteString("\n")
	}
	sum := sha256.Sum256([]byte(canonical.String()))
	return &plan{Config: c, PlanDigest: hex.EncodeToString(sum[:]), Messages: messages}, nil
}

type jsonlWriter struct {
	mu      sync.Mutex
	file    *os.File
	writer  *bufio.Writer
	failed  error
	stop    chan struct{}
	done    chan struct{}
	flushed int
}

func newJSONLWriter(path string) (*jsonlWriter, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	w := &jsonlWriter{
		file: file, writer: bufio.NewWriterSize(file, 256*1024),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-w.stop:
				close(w.done)
				return
			case <-ticker.C:
				w.mu.Lock()
				if w.failed == nil {
					if err := w.writer.Flush(); err != nil {
						w.failed = err
					}
				}
				w.mu.Unlock()
			}
		}
	}()
	return w, nil
}

func (w *jsonlWriter) emit(value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		w.setFailed(err)
		return err
	}
	encoded = append(encoded, '\n')
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed != nil {
		return w.failed
	}
	if _, err := w.writer.Write(encoded); err != nil {
		w.failed = err
		return err
	}
	w.flushed++
	if w.flushed >= 4096 {
		if err := w.writer.Flush(); err != nil {
			w.failed = err
			return err
		}
		w.flushed = 0
	}
	return nil
}

func (w *jsonlWriter) setFailed(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed == nil {
		w.failed = err
	}
}

func (w *jsonlWriter) close() error {
	close(w.stop)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed == nil {
		if err := w.writer.Flush(); err != nil {
			w.failed = err
		}
	}
	if err := w.file.Sync(); err != nil && w.failed == nil {
		w.failed = err
	}
	if err := w.file.Close(); err != nil && w.failed == nil {
		w.failed = err
	}
	return w.failed
}

func elapsedNS(origin time.Time) uint64 {
	value := time.Since(origin).Nanoseconds()
	if value < 0 {
		return 0
	}
	return uint64(value)
}

func unixNS() uint64 {
	return uint64(time.Now().UnixNano())
}

func parseFlags(args []string) (map[string]string, error) {
	values := map[string]string{}
	for i := 0; i < len(args); i += 2 {
		if !strings.HasPrefix(args[i], "--") || i+1 >= len(args) {
			return nil, fmt.Errorf("expected --flag value pairs")
		}
		if _, exists := values[args[i]]; exists {
			return nil, fmt.Errorf("duplicate flag %s", args[i])
		}
		values[args[i]] = args[i+1]
	}
	return values, nil
}

func parseUint(values map[string]string, name string, fallback uint64) (uint64, error) {
	text, ok := values[name]
	if !ok {
		return fallback, nil
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s: %s", name, text)
	}
	return value, nil
}

func parseInt(values map[string]string, name string, fallback int) (int, error) {
	value, err := parseUint(values, name, uint64(fallback))
	if err != nil {
		return 0, err
	}
	if value > uint64(^uint(0)>>1) {
		return 0, fmt.Errorf("invalid size for %s", name)
	}
	return int(value), nil
}

func parseConfig(values map[string]string) (workloadConfig, error) {
	rate, err := parseUint(values, "--rate", 100)
	if err != nil {
		return workloadConfig{}, err
	}
	interval, err := intervalForRate(rate)
	if err != nil {
		return workloadConfig{}, err
	}
	seed, err := parseUint(values, "--seed", 42)
	if err != nil {
		return workloadConfig{}, err
	}
	messages, err := parseInt(values, "--messages", 100)
	if err != nil {
		return workloadConfig{}, err
	}
	recipients, err := parseInt(values, "--recipients", 10)
	if err != nil {
		return workloadConfig{}, err
	}
	payloadBytes, err := parseInt(values, "--payload-bytes", 256)
	if err != nil {
		return workloadConfig{}, err
	}
	firstT0, err := parseUint(values, "--first-t0-ns", 50_000_000)
	if err != nil {
		return workloadConfig{}, err
	}
	publishers, err := parseInt(values, "--publishers", 1)
	if err != nil {
		return workloadConfig{}, err
	}
	maxLat, err := parseUint(values, "--max-generator-lateness-ns", 5_000_000)
	if err != nil {
		return workloadConfig{}, err
	}
	maxDelivery, err := parseUint(values, "--max-delivery-latency-ns", 100_000_000)
	if err != nil {
		return workloadConfig{}, err
	}
	config := workloadConfig{
		Seed: seed, Messages: messages, Recipients: recipients,
		PayloadBytes: payloadBytes, Rate: rate, IntervalNS: interval,
		FirstT0NS: firstT0, Publishers: publishers,
		MaxGeneratorLateness: maxLat, MaxDeliveryLatencyNS: maxDelivery,
	}
	if err := validateConfig(&config); err != nil {
		return workloadConfig{}, err
	}
	return config, nil
}

func writeFrame(w io.Writer, kind byte, payload []byte) error {
	if len(payload) > maxFrame {
		return errors.New("frame too large")
	}
	header := make([]byte, 5)
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:5], uint32(len(payload)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	return nil
}

func readFrame(r io.Reader) (byte, []byte, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(r, header); err != nil {
		return 0, nil, err
	}
	length := binary.BigEndian.Uint32(header[1:5])
	if length > maxFrame {
		return 0, nil, errors.New("frame exceeds bound")
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return header[0], payload, nil
}

func writeReady(path, backend string, port int, established int) error {
	value := map[string]any{
		"control_port": port, "pid": os.Getpid(), "backend": backend,
		"established": established, "origin_unix_ns": unixNS(),
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func sessionHeader(role, backend, endpoint, topic string, originUnix uint64, config workloadConfig, planDigest string, idle int) map[string]any {
	return map[string]any{
		"event": "session_start", "run": "m0c", "role": role,
		"backend": backend, "endpoint": endpoint, "topic": topic,
		"data_class": "real", "fault": "none", "plan_digest": planDigest,
		"config": config, "idle_connections": idle,
		"origin_unix_ns": originUnix, "at_local_ns": 0,
	}
}

func mqttOptions(endpoint, clientID string) *mqtt.ClientOptions {
	return mqtt.NewClientOptions().
		AddBroker("tcp://" + endpoint).
		SetClientID(clientID).
		SetUsername("rovqet").
		SetPassword("development").
		SetProtocolVersion(4).
		SetCleanSession(true).
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetConnectTimeout(5 * time.Second).
		SetWriteTimeout(5 * time.Second).
		SetKeepAlive(30 * time.Second).
		SetOrderMatters(true)
}

func waitToken(token mqtt.Token, timeout time.Duration) error {
	if !token.WaitTimeout(timeout) {
		return errors.New("token timeout")
	}
	return token.Error()
}

type pubSlot struct {
	client mqtt.Client
	id     int
}

func syncClock(conn net.Conn, origin time.Time, phase string, m0b *jsonlWriter) error {
	conn.SetDeadline(time.Now().Add(30 * time.Second))
	for i := 0; i < clockSyncN; i++ {
		tgSend := elapsedNS(origin)
		var ping [8]byte
		binary.BigEndian.PutUint64(ping[:], tgSend)
		if err := writeFrame(conn, kindPing, ping[:]); err != nil {
			return err
		}
		kind, payload, err := readFrame(conn)
		if err != nil {
			return err
		}
		tgRecv := elapsedNS(origin)
		if kind != kindPong || len(payload) != 24 {
			return errors.New("invalid clock sync response")
		}
		echoed := binary.BigEndian.Uint64(payload[0:8])
		if echoed != tgSend {
			return errors.New("clock sync echo mismatch")
		}
		trRecv := binary.BigEndian.Uint64(payload[8:16])
		trSend := binary.BigEndian.Uint64(payload[16:24])
		if tgRecv < tgSend {
			return errors.New("negative clock sync RTT")
		}
		rtt := tgRecv - tgSend
		sum := int64(trRecv) - int64(tgSend) + int64(trSend) - int64(tgRecv)
		offset := sum / 2
		maxError := rtt/2 + rtt%2
		if err := m0b.emit(map[string]any{
			"event": "clock_sync", "phase": phase,
			"t_g_send_ns": tgSend, "t_g_recv_ns": tgRecv,
			"t_r_recv_ns": trRecv, "t_r_send_ns": trSend,
			"rtt_ns": rtt, "offset_ns": offset, "max_error_ns": maxError,
		}); err != nil {
			return err
		}
	}
	return nil
}

func runReceiver(values map[string]string) error {
	config, err := parseConfig(values)
	if err != nil {
		return err
	}
	p, err := buildPlan(config)
	if err != nil {
		return err
	}
	backend := values["--backend"]
	endpoint := values["--endpoint"]
	topic := values["--topic"]
	if topic == "" {
		topic = "demo"
	}
	idle, err := parseInt(values, "--idle-connections", 0)
	if err != nil {
		return err
	}
	journalPath := values["--journal"]
	sessionPath := values["--sessions-journal"]
	readyPath := values["--ready-file"]
	if journalPath == "" || sessionPath == "" || readyPath == "" {
		return errors.New("missing journal or ready path")
	}
	m0b, err := newJSONLWriter(journalPath)
	if err != nil {
		return err
	}
	sessions, err := newJSONLWriter(sessionPath)
	if err != nil {
		m0b.close()
		return err
	}
	fail := func(err error) { m0b.setFailed(err); sessions.setFailed(err) }
	origin := time.Now()
	originUnix := unixNS()
	if err := m0b.emit(map[string]any{
		"event": "run_start", "run": "m0c-client", "role": "receiver",
		"data_class": "real", "fault": "none", "plan_digest": p.PlanDigest,
		"config": config, "at_local_ns": 0,
	}); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if err := sessions.emit(sessionHeader("receiver", backend, endpoint, topic, originUnix, config, p.PlanDigest, idle)); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	var framesReceived atomic.Uint64
	var errorCount atomic.Uint64
	subscribers := make([]mqtt.Client, config.Recipients)
	idles := make([]mqtt.Client, idle)
	var connectMu sync.Mutex
	var connectErr error
	recordError := func(e error) {
		connectMu.Lock()
		if connectErr == nil {
			connectErr = e
		}
		connectMu.Unlock()
	}
	sem := make(chan struct{}, 32)
	var wg sync.WaitGroup
	connectOne := func(role string, index int, target *mqtt.Client) {
		defer wg.Done()
		defer func() { <-sem }()
		begin := time.Now()
		clientName := fmt.Sprintf("%s-%d", role[:3], index)
		clientID := fmt.Sprintf("m0c-%s-%d-%d", role, index, os.Getpid())
		msgHandler := func(_ mqtt.Client, message mqtt.Message) {
			tr := elapsedNS(origin)
			body := message.Payload()
			id, publisher, identityOK := payloadIdentity(body)
			var idValue any = nil
			var pubValue any = nil
			if identityOK {
				idValue = id
				pubValue = publisher
			}
			if err := m0b.emit(map[string]any{
				"event": "received", "id": idValue, "publisher": pubValue,
				"recipient": index, "tr_local_ns": tr, "digest": digest(body),
				"payload_bytes": len(body), "identity_ok": identityOK,
			}); err != nil {
				fail(err)
			}
			framesReceived.Add(1)
		}
		options := mqttOptions(endpoint, clientID)
		client := mqtt.NewClient(options)
		if err := waitToken(client.Connect(), 5*time.Second); err != nil {
			_ = sessions.emit(map[string]any{
				"event": "connection", "client": clientName, "role": role,
				"id": index, "backend": backend, "connected": false,
				"authenticated": false, "identity": nil, "auth_required": nil,
				"elapsed_ns":  uint64(time.Since(begin).Nanoseconds()),
				"at_local_ns": elapsedNS(origin), "error": err.Error(),
			})
			recordError(fmt.Errorf("connect %s: %w", clientName, err))
			return
		}
		if role == "subscriber" {
			token := client.Subscribe(topic, 0, msgHandler)
			if err := waitToken(token, 5*time.Second); err != nil {
				_ = sessions.emit(map[string]any{
					"event": "connection", "client": clientName, "role": role,
					"id": index, "backend": backend, "connected": true,
					"authenticated": true, "identity": "mqtt-client-id:" + clientID,
					"auth_required": nil,
					"elapsed_ns":    uint64(time.Since(begin).Nanoseconds()),
					"at_local_ns":   elapsedNS(origin),
					"error":         "subscribe: " + err.Error(),
				})
				client.Disconnect(0)
				recordError(fmt.Errorf("subscribe %s: %w", clientName, err))
				return
			}
		}
		*target = client
		identity := "mqtt-client-id:" + clientID
		_ = sessions.emit(map[string]any{
			"event": "connection", "client": clientName, "role": role,
			"id": index, "backend": backend, "connected": true,
			"authenticated": true, "identity": identity, "auth_required": nil,
			"elapsed_ns":  uint64(time.Since(begin).Nanoseconds()),
			"at_local_ns": elapsedNS(origin), "error": nil,
		})
	}
	for i := 0; i < config.Recipients; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go connectOne("subscriber", i, &subscribers[i])
	}
	for i := 0; i < idle; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go connectOne("idle", i, &idles[i])
	}
	wg.Wait()
	if connectErr != nil {
		for _, client := range subscribers {
			if client != nil {
				client.Disconnect(0)
			}
		}
		for _, client := range idles {
			if client != nil {
				client.Disconnect(0)
			}
		}
		fail(connectErr)
		m0b.close()
		sessions.close()
		return connectErr
	}
	established := config.Recipients + idle
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	defer listener.Close()
	controlPort := listener.Addr().(*net.TCPAddr).Port
	if err := writeReady(readyPath, backend, controlPort, established); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	holdStop := make(chan struct{})
	minRetainedCh := make(chan int, 1)
	go func() {
		requested := established
		count := func() int {
			n := 0
			for _, client := range subscribers {
				if client != nil && client.IsConnected() {
					n++
				}
			}
			for _, client := range idles {
				if client != nil && client.IsConnected() {
					n++
				}
			}
			return n
		}
		minRetained := count()
		_ = sessions.emit(map[string]any{
			"event": "hold_sample", "phase": "start", "requested": requested,
			"established": established, "retained": minRetained,
			"at_local_ns": elapsedNS(origin),
		})
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-holdStop:
				end := count()
				if end < minRetained {
					minRetained = end
				}
				_ = sessions.emit(map[string]any{
					"event": "hold_sample", "phase": "end", "requested": requested,
					"established": established, "retained": end,
					"at_local_ns": elapsedNS(origin),
				})
				minRetainedCh <- minRetained
				return
			case <-ticker.C:
				retained := count()
				if retained < minRetained {
					minRetained = retained
				}
				_ = sessions.emit(map[string]any{
					"event": "hold_sample", "phase": "sample", "requested": requested,
					"established": established, "retained": retained,
					"at_local_ns": elapsedNS(origin),
				})
			}
		}
	}()
	conn, err := listener.Accept()
	if err != nil {
		fail(err)
		close(holdStop)
		<-minRetainedCh
		m0b.close()
		sessions.close()
		return err
	}
	defer conn.Close()
	expected := 0
	for _, message := range p.Messages {
		expected += len(message.Recipients)
	}
	for {
		conn.SetReadDeadline(time.Now().Add(300 * time.Second))
		kind, data, err := readFrame(conn)
		if err != nil {
			fail(err)
			close(holdStop)
			<-minRetainedCh
			m0b.close()
			sessions.close()
			return err
		}
		switch kind {
		case kindPing:
			if len(data) != 8 {
				err := errors.New("invalid ping payload")
				fail(err)
				close(holdStop)
				<-minRetainedCh
				m0b.close()
				sessions.close()
				return err
			}
			trRecv := elapsedNS(origin)
			trSend := elapsedNS(origin)
			response := make([]byte, 24)
			copy(response[0:8], data)
			binary.BigEndian.PutUint64(response[8:16], trRecv)
			binary.BigEndian.PutUint64(response[16:24], trSend)
			if err := writeFrame(conn, kindPong, response); err != nil {
				fail(err)
				close(holdStop)
				<-minRetainedCh
				m0b.close()
				sessions.close()
				return err
			}
		case kindStop:
			time.Sleep(200 * time.Millisecond)
			close(holdStop)
			minRetained := <-minRetainedCh
			retainedEnd := 0
			for _, client := range subscribers {
				if client != nil && client.IsConnected() {
					retainedEnd++
				}
			}
			for _, client := range idles {
				if client != nil && client.IsConnected() {
					retainedEnd++
				}
			}
			_ = sessions.emit(map[string]any{
				"event": "session_end", "at_local_ns": elapsedNS(origin),
				"established": established, "retained_min": minRetained,
				"retained_end": retainedEnd, "setup_secs": nil,
				"errors": errorCount.Load(),
			})
			_ = m0b.emit(map[string]any{
				"event": "run_end", "at_local_ns": elapsedNS(origin),
				"frames_expected": expected,
				"frames_received": int(framesReceived.Load()),
				"note":            fmt.Sprintf("backend=%s; idle_connections=%d", backend, idle),
			})
			for _, client := range subscribers {
				if client != nil {
					client.Disconnect(0)
				}
			}
			for _, client := range idles {
				if client != nil {
					client.Disconnect(0)
				}
			}
			m0bErr := m0b.close()
			sessionErr := sessions.close()
			if err := writeFrame(conn, kindStopAck, nil); err != nil {
				return err
			}
			if m0bErr != nil {
				return m0bErr
			}
			return sessionErr
		default:
			err := fmt.Errorf("unknown control frame %d", kind)
			fail(err)
			close(holdStop)
			<-minRetainedCh
			m0b.close()
			sessions.close()
			return err
		}
	}
}

func runGenerator(values map[string]string) error {
	config, err := parseConfig(values)
	if err != nil {
		return err
	}
	p, err := buildPlan(config)
	if err != nil {
		return err
	}
	backend := values["--backend"]
	endpoint := values["--endpoint"]
	topic := values["--topic"]
	if topic == "" {
		topic = "demo"
	}
	controlPort, err := strconv.Atoi(values["--control-port"])
	if err != nil {
		return errors.New("missing/invalid --control-port")
	}
	drainMS, err := parseUint(values, "--drain-ms", 1500)
	if err != nil {
		return err
	}
	if drainMS > 60_000 {
		return errors.New("drain-ms exceeds bound")
	}
	journalPath := values["--journal"]
	sessionPath := values["--sessions-journal"]
	if journalPath == "" || sessionPath == "" {
		return errors.New("missing journal path")
	}
	m0b, err := newJSONLWriter(journalPath)
	if err != nil {
		return err
	}
	sessions, err := newJSONLWriter(sessionPath)
	if err != nil {
		m0b.close()
		return err
	}
	fail := func(err error) { m0b.setFailed(err); sessions.setFailed(err) }
	sessionOrigin := time.Now()
	sessionUnix := unixNS()
	if err := sessions.emit(sessionHeader("generator", backend, endpoint, topic, sessionUnix, config, p.PlanDigest, 0)); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	publishers := make([]pubSlot, config.Publishers)
	for id := 0; id < config.Publishers; id++ {
		begin := time.Now()
		clientName := fmt.Sprintf("pub-%d", id)
		clientID := fmt.Sprintf("m0c-publisher-%d-%d", id, os.Getpid())
		client := mqtt.NewClient(mqttOptions(endpoint, clientID))
		if err := waitToken(client.Connect(), 5*time.Second); err != nil {
			_ = sessions.emit(map[string]any{
				"event": "connection", "client": clientName, "role": "publisher",
				"id": id, "backend": backend, "connected": false,
				"authenticated": false, "identity": nil, "auth_required": nil,
				"elapsed_ns":  uint64(time.Since(begin).Nanoseconds()),
				"at_local_ns": elapsedNS(sessionOrigin), "error": err.Error(),
			})
			fail(fmt.Errorf("connect %s: %w", clientName, err))
			for _, slot := range publishers {
				if slot.client != nil {
					slot.client.Disconnect(0)
				}
			}
			m0b.close()
			sessions.close()
			return fmt.Errorf("connect %s: %w", clientName, err)
		}
		publishers[id] = pubSlot{client: client, id: id}
		_ = sessions.emit(map[string]any{
			"event": "connection", "client": clientName, "role": "publisher",
			"id": id, "backend": backend, "connected": true,
			"authenticated": true, "identity": "mqtt-client-id:" + clientID,
			"auth_required": nil,
			"elapsed_ns":    uint64(time.Since(begin).Nanoseconds()),
			"at_local_ns":   elapsedNS(sessionOrigin), "error": nil,
		})
	}
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", controlPort))
	if err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	defer conn.Close()
	origin := time.Now()
	originUnix := unixNS()
	if err := m0b.emit(map[string]any{
		"event": "run_start", "run": "m0c-client", "role": "generator",
		"data_class": "real", "fault": "none", "plan_digest": p.PlanDigest,
		"config": config, "at_local_ns": 0,
	}); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if err := sessions.emit(map[string]any{
		"event": "measurement_start", "unix_ns": originUnix,
		"at_local_ns": elapsedNS(sessionOrigin),
	}); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if err := syncClock(conn, origin, "before", m0b); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	for _, message := range p.Messages {
		if err := m0b.emit(map[string]any{
			"event": "scheduled", "id": message.ID, "publisher": message.Publisher,
			"recipients": message.Recipients, "digest": message.Digest,
			"payload_bytes": message.PayloadBytes, "t0_ns": message.T0NS,
		}); err != nil {
			fail(err)
			m0b.close()
			sessions.close()
			return err
		}
	}
	bodies := make([][]byte, config.Messages)
	for index, message := range p.Messages {
		body := payload(config.Seed, message.ID, message.Publisher, message.PayloadBytes)
		if digest(body) != message.Digest {
			err := errors.New("internal payload digest mismatch")
			fail(err)
			m0b.close()
			sessions.close()
			return err
		}
		bodies[index] = body
	}
	type job struct {
		id   uint64
		body []byte
	}
	channels := make([]chan job, config.Publishers)
	var workerWG sync.WaitGroup
	var workerMu sync.Mutex
	var workerErr error
	setWorkerErr := func(e error) {
		workerMu.Lock()
		if workerErr == nil {
			workerErr = e
		}
		workerMu.Unlock()
	}
	for index := 0; index < config.Publishers; index++ {
		channels[index] = make(chan job, 64)
		client := publishers[index].client
		workerWG.Add(1)
		go func(ch chan job) {
			defer workerWG.Done()
			for job := range ch {
				t1 := elapsedNS(origin)
				if err := m0b.emit(map[string]any{
					"event": "attempted", "id": job.id, "attempt": 0,
					"t1_ns": t1,
				}); err != nil {
					setWorkerErr(err)
					continue
				}
				t2 := elapsedNS(origin)
				token := client.Publish(topic, 0, false, job.body)
				outcome := "published_unconfirmed"
				var ta any = nil
				waitErr := waitToken(token, 5*time.Second)
				if waitErr != nil {
					outcome = "unknown"
				} else {
					ta = elapsedNS(origin)
				}
				if err := m0b.emit(map[string]any{
					"event": "sent", "id": job.id, "attempt": 0,
					"t2_ns": t2,
				}); err != nil {
					setWorkerErr(err)
					continue
				}
				if err := m0b.emit(map[string]any{
					"event": "outcome", "id": job.id, "attempt": 0,
					"outcome": outcome, "ta_ns": ta,
				}); err != nil {
					setWorkerErr(err)
				}
			}
		}(channels[index])
	}
	for index, message := range p.Messages {
		target := origin.Add(time.Duration(message.T0NS) * time.Nanosecond)
		time.Sleep(time.Until(target))
		channels[message.Publisher] <- job{id: message.ID, body: bodies[index]}
	}
	for _, ch := range channels {
		close(ch)
	}
	workerWG.Wait()
	if workerErr != nil {
		fail(workerErr)
		m0b.close()
		sessions.close()
		return workerErr
	}
	time.Sleep(time.Duration(drainMS) * time.Millisecond)
	if err := syncClock(conn, origin, "after", m0b); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if err := writeFrame(conn, kindStop, nil); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	kind, _, err := readFrame(conn)
	if err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if kind != kindStopAck {
		err := errors.New("invalid stop acknowledgement")
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if err := m0b.emit(map[string]any{
		"event": "run_end", "at_local_ns": elapsedNS(origin),
		"frames_expected": nil, "frames_received": nil,
		"note": fmt.Sprintf("backend=%s", backend),
	}); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	if err := sessions.emit(map[string]any{
		"event": "session_end", "at_local_ns": elapsedNS(sessionOrigin),
		"established": config.Publishers, "retained_min": nil,
		"retained_end": nil, "setup_secs": nil, "errors": 0,
	}); err != nil {
		fail(err)
		m0b.close()
		sessions.close()
		return err
	}
	for _, slot := range publishers {
		if slot.client != nil {
			slot.client.Disconnect(250)
		}
	}
	m0bErr := m0b.close()
	sessionErr := sessions.close()
	if m0bErr != nil {
		return m0bErr
	}
	return sessionErr
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: m0c-mqtt-client <receiver|generator> --backend mqtt --endpoint 127.0.0.1:PORT ...")
		os.Exit(2)
	}
	mode := os.Args[1]
	values, err := parseFlags(os.Args[2:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if values["--backend"] != "mqtt" {
		fmt.Fprintln(os.Stderr, "mqtt client requires --backend mqtt")
		os.Exit(2)
	}
	if values["--endpoint"] == "" {
		fmt.Fprintln(os.Stderr, "missing --endpoint")
		os.Exit(2)
	}
	var runErr error
	switch mode {
	case "receiver":
		runErr = runReceiver(values)
	case "generator":
		runErr = runGenerator(values)
	default:
		runErr = fmt.Errorf("unknown mode %s", mode)
	}
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "m0c-mqtt-client: %v\n", runErr)
		os.Exit(2)
	}
}
