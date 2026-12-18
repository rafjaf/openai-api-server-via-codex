package app

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/zaf/g711"
)

const realtimeModel = "gpt-live-1.1-codex"
const realtimeInstructions = "Answer the user directly in a natural voice. Be concise. No background agent or tools are available. Do not delegate."
const audioInterval = 20 * time.Millisecond
const pcmFrameBytes = 24000 * 2 / 50

// GPT-Live uses WebRTC for both audio directions and a separate authenticated
// WebSocket for transcripts and control. The client sees only local IDs and events.
type realtimeCall struct {
	peer   *webrtc.PeerConnection
	track  *webrtc.TrackLocalStaticSample
	events *websocket.Conn
	audio  chan []byte
	failed chan struct{}
}

func (c *realtimeCall) close() {
	if c.events != nil {
		c.events.CloseNow()
	}
	c.peer.Close()
}

func (c *realtimeCall) fail() {
	select {
	case c.failed <- struct{}{}:
	default:
	}
}

func (b *backend) startRealtime(ctx context.Context, model, voice, instructions string) (*realtimeCall, error) {
	// PCMU is supported by Codex and keeps the packaged server CGO-free.
	codec := webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMU, ClockRate: 8000, Channels: 1}
	var engine webrtc.MediaEngine
	if err := engine.RegisterCodec(webrtc.RTPCodecParameters{RTPCodecCapability: codec, PayloadType: 0}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, err
	}
	peer, err := webrtc.NewAPI(webrtc.WithMediaEngine(&engine)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, err
	}
	c := &realtimeCall{peer: peer, audio: make(chan []byte, 50), failed: make(chan struct{}, 1)}
	ready := make(chan struct{}, 1)
	success := false
	defer func() {
		if !success {
			c.close()
		}
	}()
	peer.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		switch state {
		case webrtc.PeerConnectionStateConnected:
			select {
			case ready <- struct{}{}:
			default:
			}
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed:
			c.fail()
		}
	})
	peer.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		for {
			pkt, _, err := track.ReadRTP()
			if err != nil {
				c.fail()
				return
			}
			select {
			case c.audio <- pkt.Payload:
			default:
				c.fail()
				return
			}
		}
	})
	c.track, err = webrtc.NewTrackLocalStaticSample(codec, "audio", "realtime")
	if err != nil {
		return nil, err
	}
	sender, err := peer.AddTrack(c.track)
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			if _, _, err := sender.ReadRTCP(); err != nil {
				return
			}
		}
	}()
	offer, err := peer.CreateOffer(nil)
	if err != nil {
		return nil, err
	}
	if err = peer.SetLocalDescription(offer); err != nil {
		return nil, err
	}
	// Send the original offer without disclosing local ICE candidate addresses.
	answer, events, err := b.negotiateRealtime(ctx, offer.SDP, model, voice, instructions)
	if err != nil {
		return nil, err
	}
	c.events = events
	if err = peer.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer}); err != nil {
		return nil, err
	}
	select {
	case <-ready:
		success = true
		return c, nil
	case <-c.failed:
		return nil, &backendError{502, "Codex realtime media connection failed."}
	case <-ctx.Done():
		return nil, &backendError{504, "Codex realtime media connection timed out."}
	}
}

var realtimeCallID = regexp.MustCompile(`^(rtc_[a-zA-Z0-9_-]{1,128}|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$`)

func (b *backend) negotiateRealtime(ctx context.Context, offer, model, voice, instructions string) (string, *websocket.Conn, error) {
	target, err := resolveProxyURL(b.cfg.BackendURL, "realtime/calls", "intent=quicksilver&architecture=avas")
	if err != nil {
		return "", nil, &backendError{400, "Invalid backend URL."}
	}
	data, _ := json.Marshal(map[string]any{
		"sdp": offer,
		"session": map[string]any{
			"model": model, "instructions": instructions,
			"audio":      map[string]any{"output": map[string]string{"voice": voice}},
			"delegation": map[string]string{"type": "client"},
		},
	})
	session, thread := uuid.NewString(), uuid.NewString()
	headers := func(cred credentials) http.Header {
		h := b.headers(cred, false, "")
		h.Set("OpenAI-Alpha", "quicksilver=v2")
		h.Set("Session-Id", session)
		h.Set("X-Session-Id", session)
		h.Set("Thread-Id", thread)
		return h
	}
	client := *b.client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := b.doAuthenticatedWith(&client, func(cred credentials) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, "POST", target.String(), bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		req.Header = headers(cred)
		req.Header.Set("Content-Type", "application/json")
		return req, nil
	})
	if err != nil {
		return "", nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		status := resp.StatusCode
		if status < 400 || status > 599 {
			status = 502
		}
		return "", nil, &backendError{status, "Codex realtime call rejected."}
	}
	const maxAnswer = 128 << 10
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil || len(answer) > maxAnswer || !bytes.HasPrefix(answer, []byte("v=0")) {
		return "", nil, &backendError{502, "Invalid Codex realtime answer."}
	}
	// Extract only the ID. Never follow an upstream Location with credentials.
	loc, err := url.Parse(resp.Header.Get("Location"))
	if err != nil {
		return "", nil, &backendError{502, "Invalid Codex call location."}
	}
	id := loc.Path[strings.LastIndex(loc.Path, "/")+1:]
	if !realtimeCallID.MatchString(id) {
		return "", nil, &backendError{502, "Invalid Codex call ID."}
	}
	base := b.cfg.BackendURL
	if strings.TrimRight(base, "/") == defaultBackendURL {
		base = "https://api.openai.com"
	}
	sideband, err := resolveProxyURL(base, "v1/live/"+id, "")
	if err != nil {
		return "", nil, err
	}
	events, _, err := b.dialAuthenticatedSocket(ctx, sideband.String(), headers)
	if err != nil {
		return "", nil, err
	}
	events.SetReadLimit(1 << 20)
	return string(answer), events, nil
}

func (c *realtimeCall) sendAudio(pcm []byte) error {
	data := make([]byte, 160)
	for i := range data {
		var sum int
		for j := 0; j < 3; j++ {
			k := i*6 + 2*j
			sum += int(int16(binary.LittleEndian.Uint16(pcm[k:])))
		}
		data[i] = g711.EncodeUlawFrame(int16(sum / 3))
	}
	return c.track.WriteSample(media.Sample{Data: data, Duration: audioInterval})
}
