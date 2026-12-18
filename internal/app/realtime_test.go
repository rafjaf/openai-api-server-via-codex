package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/zaf/g711"
)

func realtimeURL(target string) string { return strings.TrimSuffix(target, "responses") + "realtime" }

func TestRealtimeHandshakeAndRedaction(t *testing.T) {
	var calls atomic.Int32
	s, target := websocketTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/realtime/calls" || r.URL.Query().Get("intent") != "quicksilver" || r.URL.Query().Get("architecture") != "avas" || r.Header.Get("OpenAI-Alpha") != "quicksilver=v2" {
			t.Error("wrong native call request")
		}
		if r.Header.Get("Authorization") == "Bearer "+contractAPIKey || r.Header.Get("ChatGPT-Account-ID") != "acct_go_test" {
			t.Error("bad credential substitution")
		}
		http.Error(w, "access_token=upstream-secret", 401)
	}, func(c *config) { c.Concurrency = 1 })
	target = realtimeURL(target)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	for _, tc := range []struct {
		query, key, origin string
		status             int
	}{
		{"", "invalid", "", 401}, {"", contractAPIKey, "https://other.invalid", 403}, {"?model=bad", contractAPIKey, "", 400}, {"?voice=bad", contractAPIKey, "", 400},
	} {
		_, resp, err := websocket.Dial(ctx, target+tc.query, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + tc.key}, "Origin": {tc.origin}}})
		if err == nil || resp == nil || resp.StatusCode != tc.status {
			t.Fatalf("expected HTTP %d: %v", tc.status, err)
		}
	}
	conn := dialTestWebSocket(t, target)
	var event map[string]any
	if err := wsjson.Read(ctx, conn, &event); err != nil || event["type"] != "session.created" {
		t.Fatal("missing session", err)
	}
	_, resp, err := websocket.Dial(ctx, target, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + contractAPIKey}}})
	if err == nil || resp == nil || resp.StatusCode != 503 || calls.Load() != 0 {
		t.Fatal("session did not reserve a slot before call setup")
	}
	if err := wsjson.Write(ctx, conn, map[string]any{"type": "input_audio_buffer.append", "audio": "AAA="}); err != nil {
		t.Fatal(err)
	}
	_, data, err := conn.Read(ctx)
	if err != nil || decodeWebSocketEvent(data)["type"] != "error" || bytes.Contains(data, []byte("upstream-secret")) || calls.Load() != 2 {
		t.Fatalf("expected redacted error after one retry, calls=%d err=%v", calls.Load(), err)
	}
	_ = conn.CloseNow()
	waitTrackedWebSockets(t, s, 0)
}

// An in-process WebRTC peer and control socket exercise both native transports
// without an account, microphone, public STUN server or external service.
func TestRealtimeVoiceRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	peer, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	audio, err := webrtc.NewTrackLocalStaticSample(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMU, ClockRate: 8000, Channels: 1}, "reply", "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = peer.AddTrack(audio); err != nil {
		t.Fatal(err)
	}
	heard := make(chan struct{}, 1)
	peer.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		for {
			packet, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			if len(packet.Payload) == 160 && g711.DecodeUlawFrame(packet.Payload[0]) > 1000 {
				select {
				case heard <- struct{}{}:
				default:
				}
				return
			}
		}
	})
	done := make(chan struct{})
	s, target := websocketTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" || r.Header.Get("ChatGPT-Account-ID") != "acct_go_test" || r.Header.Get("X-Session-Id") == "" {
			t.Error("missing native auth or session headers")
		}
		switch r.URL.Path {
		case "/realtime/calls":
			var offer struct {
				SDP     string
				Session map[string]any
			}
			if json.NewDecoder(r.Body).Decode(&offer) != nil || offer.Session["model"] != realtimeModel || offer.Session["instructions"] != "Test instructions" || mapAny(mapAny(offer.Session["audio"])["output"])["voice"] != "ember" {
				t.Error("bad session")
				return
			}
			if err := peer.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offer.SDP}); err != nil {
				t.Error(err)
				return
			}
			answer, err := peer.CreateAnswer(nil)
			if err != nil {
				t.Error(err)
				return
			}
			gathered := webrtc.GatheringCompletePromise(peer)
			if err := peer.SetLocalDescription(answer); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-gathered:
			case <-ctx.Done():
				return
			}
			w.Header().Set("Location", "/v1/live/rtc_test")
			w.WriteHeader(201)
			_, _ = w.Write([]byte(peer.LocalDescription().SDP))
		case "/v1/live/rtc_test":
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.CloseNow()
			select {
			case <-heard:
			case <-ctx.Done():
				return
			}
			if err := audio.WriteSample(media.Sample{Data: bytes.Repeat([]byte{g711.EncodeUlawFrame(4000)}, 160), Duration: audioInterval}); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-done:
			case <-ctx.Done():
				return
			}
			for _, event := range []string{
				`{"type":"input_transcript.added","item":{"text":"Hello"}}`,
				`{"type":"turn.done","turn":{"role":"user","transcript":"Hello"}}`,
				`{"type":"output_transcript.added","item":{"text":"Hi"}}`,
				`{"type":"turn.done","turn":{"role":"assistant","transcript":"Hi"}}`,
			} {
				if conn.Write(ctx, websocket.MessageText, []byte(event)) != nil {
					return
				}
			}
			_, _, _ = conn.Read(ctx)
		default:
			t.Error("unexpected native path")
			http.NotFound(w, r)
		}
	}, func(c *config) { c.Timeout = 8 * time.Second })
	conn := dialTestWebSocket(t, realtimeURL(target)+"?model=gpt-realtime")
	read := func(kind string) map[string]any {
		t.Helper()
		var event map[string]any
		if err := wsjson.Read(ctx, conn, &event); err != nil || event["type"] != kind || event["event_id"] == nil {
			t.Fatalf("want %s, got %v, err=%v", kind, event["type"], err)
		}
		return event
	}
	send := func(event string) {
		t.Helper()
		if err := conn.Write(ctx, websocket.MessageText, []byte(event)); err != nil {
			t.Fatal(err)
		}
	}
	read("session.created")
	send(`{"type":"session.update","session":{"type":"realtime","instructions":"Test instructions","audio":{"output":{"voice":"ember"}}}}`)
	read("session.updated")
	send(`{"type":"session.update","session":{"instructions":"Too late"}}`)
	read("error")
	send(`{"type":"input_audio_buffer.append","audio":"` + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0, 16}, 4800)) + `"}`)
	id := mapAny(read("response.created")["response"])["id"]
	delta := read("response.output_audio.delta")
	pcm, err := base64.StdEncoding.DecodeString(stringValue(delta["delta"]))
	if err != nil || len(pcm) != pcmFrameBytes || pcm[1] == 0 || delta["response_id"] != id {
		t.Fatal("bad audio delta")
	}
	close(done)
	input := read("conversation.item.input_audio_transcription.delta")
	if read("conversation.item.input_audio_transcription.completed")["item_id"] != input["item_id"] {
		t.Fatal("input ID changed")
	}
	read("response.output_audio_transcript.delta")
	read("response.output_audio.done")
	if read("response.output_audio_transcript.done")["transcript"] != "Hi" {
		t.Fatal("missing transcript")
	}
	result := mapAny(read("response.done")["response"])
	if result["id"] != id || result["status"] != "completed" {
		t.Fatal("bad terminal response")
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
	waitTrackedWebSockets(t, s, 0)
}
