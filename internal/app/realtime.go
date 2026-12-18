package app

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/zaf/g711"
)

type realtimeBackend interface {
	startRealtime(context.Context, string, string, string) (*realtimeCall, error)
}

func (s *server) serveRealtime(w http.ResponseWriter, r *http.Request) {
	b, ok := s.backend.(realtimeBackend)
	if !ok {
		writeError(w, 501, "Realtime backend unavailable.", "api_error", nil, nil)
		return
	}
	query := r.URL.Query()
	if query.Has("call_id") || query.Has("intent") {
		writeError(w, 400, "Only new Codex voice conversations are supported.", "invalid_request_error", nil, "unsupported_parameter")
		return
	}
	model := query.Get("model")
	switch model {
	case "", "gpt-realtime":
		model = realtimeModel
	case realtimeModel, "gpt-live-1-codex":
	default:
		writeError(w, 400, "Unsupported Codex realtime model.", "invalid_request_error", strPtr("model"), "model_not_found")
		return
	}
	voice := query.Get("voice")
	if voice == "" {
		voice = "cove"
	}
	if !validRealtimeVoice(voice) {
		writeError(w, 400, "Unsupported Codex realtime voice.", "invalid_request_error", strPtr("voice"), "invalid_value")
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stopCtx, stop := context.WithCancel(ctx)
	defer stop()
	if !s.trackWebSocket(conn, stop, cancel) {
		return
	}
	defer s.untrackWebSocket(conn)
	session := &realtimeSession{model: model, voice: voice, id: newID("sess"), instructions: realtimeInstructions}
	session.emit = func(event map[string]any) error {
		event["event_id"] = newID("event")
		data, _ := json.Marshal(event)
		return s.writeWebSocket(ctx, conn, websocket.MessageText, data)
	}
	if session.sessionEvent("session.created") != nil {
		return
	}
	// Codex fixes voice and instructions at call creation. Wait for the first
	// valid update or audio append before sending the native offer.
	setup, endSetup := context.WithCancel(stopCtx)
	idle := time.NewTimer(s.cfg.Timeout)
	defer idle.Stop()
	defer endSetup()
	client := readRealtime(ctx, conn, endSetup)
	for !session.configured && len(session.input) == 0 {
		select {
		case <-idle.C:
			_ = conn.Close(websocket.StatusPolicyViolation, "Realtime session setup timed out.")
			return
		case <-setup.Done():
			_ = conn.Close(websocket.StatusGoingAway, "")
			return
		case event, ok := <-client:
			if !ok || session.clientEvent(event) != nil {
				return
			}
		}
	}
	idle.Stop()
	handshake, endHandshake := context.WithTimeout(setup, s.cfg.Timeout)
	call, err := b.startRealtime(handshake, model, session.voice, session.instructions)
	endHandshake()
	endSetup()
	if err != nil {
		if stopCtx.Err() == nil {
			s.debugWebSocket("realtime_setup_failed")
			event := realtimeError("server_error", "Codex realtime connection failed.")
			if be, ok := err.(*backendError); ok {
				event["status"] = be.Status
				mapAny(event["error"])["message"] = be.Message
			}
			_ = session.emit(event)
		}
		_ = conn.Close(websocket.StatusInternalError, "")
		return
	}
	defer call.close()
	s.debugWebSocket("realtime_connected")
	defer s.debugWebSocket("realtime_disconnected")
	session.call = call
	if session.configured && session.sessionEvent("session.updated") != nil {
		return
	}
	go func() {
		if s.keepWebSocketAlive(ctx, call.events, 20*time.Second) != nil {
			call.fail()
		}
	}()
	code := session.run(stopCtx, client, readRealtime(ctx, call.events, nil))
	_ = conn.Close(code, "")
}

// Bound the number and size of outstanding messages in each direction.
func readRealtime(ctx context.Context, conn *websocket.Conn, onClose func()) <-chan map[string]any {
	ch := make(chan map[string]any, 1)
	go func() {
		defer close(ch)
		if onClose != nil {
			defer onClose()
		}
		for {
			kind, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var event map[string]any
			if kind == websocket.MessageText {
				event = decodeWebSocketEvent(data)
			}
			select {
			case ch <- event:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch
}

type realtimeSession struct {
	call                           *realtimeCall
	emit                           func(map[string]any) error
	model, voice, id, instructions string
	input                          []byte
	userID, responseID, itemID     string
	speaking, configured           bool
	previousSample                 int
}

func realtimeError(kind, message string) map[string]any {
	return map[string]any{"type": "error", "error": map[string]any{"type": kind, "message": message}}
}

func (s *realtimeSession) sessionEvent(kind string) error {
	format := map[string]any{"type": "audio/pcm", "rate": 24000}
	return s.emit(map[string]any{"type": kind, "session": map[string]any{
		"type": "realtime", "id": s.id, "model": s.model, "instructions": s.instructions, "output_modalities": []string{"audio"},
		"audio": map[string]any{"input": map[string]any{"format": format}, "output": map[string]any{"format": format, "voice": s.voice}},
	}})
}

func (s *realtimeSession) run(ctx context.Context, client, upstream <-chan map[string]any) websocket.StatusCode {
	tick := time.NewTicker(audioInterval)
	defer tick.Stop()
	for {
		var err error
		select {
		case <-ctx.Done():
			return websocket.StatusGoingAway
		case <-s.call.failed:
			_ = s.emit(realtimeError("server_error", "Codex realtime media disconnected."))
			return websocket.StatusInternalError
		case event, ok := <-client:
			if !ok {
				return websocket.StatusNormalClosure
			}
			err = s.clientEvent(event)
		case event, ok := <-upstream:
			if !ok || event == nil || event["type"] == "error" {
				_ = s.emit(realtimeError("server_error", "Codex realtime control connection failed."))
				return websocket.StatusInternalError
			}
			err = s.upstreamEvent(event)
		case data := <-s.call.audio:
			err = s.outputAudio(data)
		case <-tick.C:
			// WebRTC needs a continuous clock, including silence between appends.
			var frame [pcmFrameBytes]byte
			n := copy(frame[:], s.input)
			s.input = s.input[n:]
			err = s.call.sendAudio(frame[:])
		}
		if err != nil {
			return websocket.StatusInternalError
		}
	}
}

func (s *realtimeSession) clientEvent(event map[string]any) error {
	invalid := func(msg string) error {
		e := realtimeError("invalid_request_error", msg)
		if id, ok := event["event_id"].(string); ok {
			mapAny(e["error"])["event_id"] = id
		}
		return s.emit(e)
	}
	switch event["type"] {
	case "input_audio_buffer.append":
		audio, _ := event["audio"].(string)
		pcm, err := base64.StdEncoding.DecodeString(audio)
		if err != nil || len(pcm) == 0 || len(pcm)%2 != 0 {
			return invalid("Expected base64 mono PCM16 audio at 24000 Hz.")
		}
		if len(s.input)+len(pcm) > 30*48000 {
			return invalid("Realtime input queue exceeds 30 seconds.")
		}
		s.input = append(s.input, pcm...)
		return nil
	case "input_audio_buffer.clear":
		s.input = nil
		return s.emit(map[string]any{"type": "input_audio_buffer.cleared"})
	case "session.update":
		update := mapAny(event["session"])
		if update == nil {
			return invalid("Expected a realtime session.")
		}
		if s.call != nil {
			return invalid("Codex realtime settings are fixed after call setup.")
		}
		voice := s.voice
		for key, v := range update {
			switch key {
			case "type":
				if v != "realtime" {
					return invalid("Only realtime sessions are supported.")
				}
			case "output_modalities":
				if modes := sliceAny(v); len(modes) != 1 || modes[0] != "audio" {
					return invalid("Only audio output is supported.")
				}
			case "audio":
				var ok bool
				voice, ok = realtimeAudioSettings(mapAny(v), voice)
				if !ok {
					return invalid("Unsupported audio setting. Use mono PCM16 at 24000 Hz and a Codex voice.")
				}
			case "instructions":
				if _, ok := v.(string); !ok {
					return invalid("Expected string instructions.")
				}
			default:
				return invalid("Unsupported Codex realtime session setting.")
			}
		}
		if instructions, ok := update["instructions"].(string); ok {
			s.instructions = instructions
		}
		s.voice = voice
		s.configured = true
		return nil
	default:
		return invalid("Unsupported event. Codex voice detects turns automatically.")
	}
}

func (s *realtimeSession) upstreamEvent(event map[string]any) error {
	switch event["type"] {
	case "input_transcript.added":
		if s.userID == "" {
			s.userID = newID("item")
		}
		return s.emit(map[string]any{
			"type":    "conversation.item.input_audio_transcription.delta",
			"item_id": s.userID, "content_index": 0, "delta": stringValue(mapAny(event["item"])["text"]),
		})
	case "output_transcript.added":
		if err := s.startResponse(); err != nil {
			return err
		}
		return s.part("response.output_audio_transcript.delta", "delta", stringValue(mapAny(event["item"])["text"]))
	case "turn.done":
		turn := mapAny(event["turn"])
		transcript := stringValue(turn["transcript"])
		switch turn["role"] {
		case "user":
			if s.userID == "" {
				s.userID = newID("item")
			}
			id := s.userID
			s.userID = ""
			return s.emit(map[string]any{
				"type":    "conversation.item.input_audio_transcription.completed",
				"item_id": id, "content_index": 0, "transcript": transcript,
			})
		case "assistant":
			return s.finishResponse(transcript)
		}
	case "delegation.created":
		return s.emit(realtimeError("server_error", "Codex requested an unavailable background agent."))
	}
	return nil
}

func (s *realtimeSession) startResponse() error {
	if s.responseID != "" {
		return nil
	}
	s.responseID, s.itemID = newID("resp"), newID("item")
	return s.response("response.created", "in_progress", []any{})
}

func (s *realtimeSession) response(kind, status string, output []any) error {
	return s.emit(map[string]any{
		"type": kind, "response": map[string]any{
			"id": s.responseID, "object": "realtime.response", "status": status, "output": output,
		},
	})
}

func (s *realtimeSession) part(kind, key, value string) error {
	e := map[string]any{"type": kind, "response_id": s.responseID, "item_id": s.itemID, "output_index": 0, "content_index": 0}
	if key != "" {
		e[key] = value
	}
	return s.emit(e)
}

func (s *realtimeSession) finishResponse(transcript string) error {
	if err := s.startResponse(); err != nil {
		return err
	}
	if err := s.part("response.output_audio.done", "", ""); err != nil {
		return err
	}
	if err := s.part("response.output_audio_transcript.done", "transcript", transcript); err != nil {
		return err
	}
	item := map[string]any{
		"type": "message", "role": "assistant", "status": "completed", "id": s.itemID,
		"content": []any{map[string]any{"type": "output_audio", "transcript": transcript}},
	}
	err := s.response("response.done", "completed", []any{item})
	s.responseID, s.itemID, s.speaking = "", "", false
	return err
}

func (s *realtimeSession) outputAudio(data []byte) error {
	// Codex sends silent RTP even when no response is active.
	pcm := make([]byte, len(data)*6)
	for i, b := range data {
		sample := g711.DecodeUlawFrame(b)
		if sample > 32 || sample < -32 {
			s.speaking = true
		}
		// Interpolate across packet boundaries from 8 kHz to 24 kHz.
		for j := 1; j <= 3; j++ {
			value := (s.previousSample*(3-j) + int(sample)*j) / 3
			binary.LittleEndian.PutUint16(pcm[6*i+2*(j-1):], uint16(value))
		}
		s.previousSample = int(sample)
	}
	if !s.speaking {
		return nil
	}
	if err := s.startResponse(); err != nil {
		return err
	}
	return s.part("response.output_audio.delta", "delta", base64.StdEncoding.EncodeToString(pcm))
}

func validRealtimeVoice(voice string) bool {
	switch voice {
	case "arbor", "breeze", "cove", "ember", "juniper", "maple", "sol", "spruce", "vale":
		return true
	}
	return false
}

func realtimeAudioSettings(audio map[string]any, voice string) (string, bool) {
	if audio == nil {
		return "", false
	}
	for direction, config := range audio {
		opts := mapAny(config)
		if (direction != "input" && direction != "output") || opts == nil {
			return "", false
		}
		for name, val := range opts {
			if name == "voice" && direction == "output" {
				voice, _ = val.(string)
				if !validRealtimeVoice(voice) {
					return "", false
				}
				continue
			}
			format := mapAny(val)
			if name != "format" || format["type"] != "audio/pcm" || format["rate"] != json.Number("24000") {
				return "", false
			}
		}
	}
	return voice, true
}
