// Command yelken-load measures how many viewers a node can carry. It
// publishes synthetic streams, connects viewers in steps, and for each step
// reports what the node spent and what the viewers actually received.
//
// The generator and the node normally share a machine, and the generator
// does roughly as much work per packet as the node does. Numbers taken near
// the point where the machine runs out of cores say as much about the
// generator as about the node.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"yelken/internal/media"
	"yelken/internal/synth"
)

// window collects what viewers received during one measurement period.
type window struct {
	bytes     atomic.Uint64
	video     atomic.Int64 // video packets
	lost      atomic.Int64 // gaps seen in video sequence numbers
	recovered atomic.Int64 // late or retransmitted video packets
	stalls    atomic.Int64 // gaps of more than stallGap between video packets
	latency   [latencyBuckets]atomic.Uint64
}

const (
	latencyBuckets = 2000 // one per millisecond; the last also holds everything slower
	stallGap       = 400 * time.Millisecond
)

var (
	current     atomic.Pointer[window]
	connected   atomic.Int64
	failed      atomic.Int64
	reconnected atomic.Int64 // viewers that lost their edge and came back
	republished atomic.Int64 // publishers that lost their origin and came back

	streamsMu  sync.Mutex
	streams    []*atomic.Int32 // layer last seen on each video stream, -1 before any
	lastPacket []*atomic.Int64 // when each video stream last delivered a packet
)

func main() {
	var (
		node       = flag.String("node", "http://127.0.0.1:8080", "base URL of the node or router under test")
		channel    = flag.String("channel", "load", "channel name")
		publishers = flag.Int("publishers", 1, "synthetic publishers to start on each channel")
		channels   = flag.Int("channels", 1, "channels to spread publishers and viewers over")
		ratesFlag  = flag.String("rates", "150000,500000,1500000", "bits per second of each simulcast layer, lowest first")
		stepsFlag  = flag.String("steps", "250,500,1000,1500,2000", "viewer counts to measure at")
		ramp       = flag.Int("ramp", 100, "viewers to connect per second")
		settle     = flag.Duration("settle", 8*time.Second, "wait after reaching a step before measuring")
		hold       = flag.Duration("hold", 10*time.Second, "how long to measure each step")
		token      = flag.String("token", "", "token allowing publish and view on the channel, if the node requires one")
		admin      = flag.String("admin-token", "", "the node's -admin-token, if it has one, to read its /stats")
		timeline   = flag.Duration("timeline", 0, "after the last step, print what viewers receive once a second for this long")
		statsURL   = flag.String("stats", "", "URL of the node's /stats (default: <node>/stats)")
	)
	flag.Parse()
	adminToken = *admin
	rates := ints(*ratesFlag)
	steps := ints(*stepsFlag)
	if *statsURL == "" {
		*statsURL = *node + "/stats"
	}
	api := synth.API(strings.Contains(*node, "127.0.0.1") || strings.Contains(*node, "localhost"))
	current.Store(&window{})

	name := func(c int) string {
		if *channels == 1 {
			return *channel
		}
		return fmt.Sprintf("%s-%d", *channel, c)
	}
	for i := 0; i < *publishers**channels; i++ {
		url := fmt.Sprintf("%s/whip/%s?publisher=pub%d&token=%s", *node, name(i%*channels), i / *channels, *token)
		p, err := synth.StartPublisher(api, url, rates)
		if err != nil {
			fmt.Fprintln(os.Stderr, "publisher:", err)
			os.Exit(1)
		}
		// Like a real client, a publisher that loses its origin goes back
		// to the router and tries again until it is taken.
		go func() {
			for {
				<-p.Done()
				p.Close()
				for {
					time.Sleep(500 * time.Millisecond)
					if p, err = synth.StartPublisher(api, url, rates); err == nil {
						republished.Add(1)
						break
					}
				}
			}
		}()
	}
	fmt.Printf("%d channel(s), %d publisher(s) each, layers %v bit/s; a viewer on the top layers receives about %.1f Mbit/s\n\n",
		*channels, *publishers, rates, float64(*publishers*(rates[len(rates)-1]+40_000))/1e6)
	time.Sleep(2 * time.Second)

	fmt.Println("viewers  node    gen     sent    loss   latency ms     stalls  top     resent  worker  heap  gorou-")
	fmt.Println("         cores   cores   Mbit/s  %      p50  p99  max  /min    layer%  /s      drops   MB    tines")
	whep := func(i int) string { return fmt.Sprintf("%s/whep/%s?token=%s", *node, name(i%*channels), *token) }
	sem := make(chan struct{}, 48)
	have := 0
	for _, target := range steps {
		gap := time.Second / time.Duration(*ramp)
		for ; have < target; have++ {
			sem <- struct{}{}
			url := whep(have)
			go func() {
				defer func() { <-sem }()
				if err := startViewer(api, url, *publishers); err != nil {
					failed.Add(1)
				}
			}()
			time.Sleep(gap)
		}
		time.Sleep(*settle)

		before, errB := fetchStats(*statsURL)
		genBefore, t0 := cpuSeconds(), time.Now()
		w := &window{}
		current.Store(w)
		time.Sleep(*hold)
		after, errA := fetchStats(*statsURL)
		secs := time.Since(t0).Seconds()
		genCores := (cpuSeconds() - genBefore) / secs
		if errB != nil || errA != nil {
			fmt.Fprintln(os.Stderr, "stats:", errB, errA)
			os.Exit(1)
		}

		video, lost := w.video.Load(), max(w.lost.Load()-w.recovered.Load(), 0)
		p50, p99, pmax := percentiles(w)
		fmt.Printf("%-8d %-7.2f %-7.2f %-7.0f %-6.2f %-4d %-4d %-4d %-7.0f %-7.0f %-7.0f %-7d %-5.0f %d\n",
			connected.Load(),
			(after.CPUSeconds-before.CPUSeconds)/secs, genCores,
			float64(after.SentBytes-before.SentBytes)*8/secs/1e6,
			100*float64(lost)/float64(max(video+lost, 1)),
			p50, p99, pmax,
			float64(w.stalls.Load())*60/secs,
			topLayerShare(len(rates)-1),
			float64(after.Resent-before.Resent)/secs,
			after.Dropped-before.Dropped, after.HeapMB, after.Goroutines)
		if f := failed.Load(); f > 0 {
			fmt.Printf("         (%d viewers failed to connect so far)\n", f)
		}
	}

	// The timeline is for watching a failure happen: kill a node while it
	// runs and see how many viewers lose their picture and for how long.
	if *timeline > 0 {
		fmt.Println("\nsecond  receiving  Mbit/s  loss%  viewers-reconnected  publishers-reconnected")
		start := time.Now()
		for time.Since(start) < *timeline {
			w := &window{}
			current.Store(w)
			time.Sleep(time.Second)
			video, lost := w.video.Load(), max(w.lost.Load()-w.recovered.Load(), 0)
			fmt.Printf("%-7.0f %-10d %-7.0f %-6.2f %-20d %d\n",
				time.Since(start).Seconds(), receiving(), float64(w.bytes.Load())*8/1e6,
				100*float64(lost)/float64(max(video+lost, 1)), reconnected.Load(), republished.Load())
		}
	}
}

// receiving counts video streams that delivered a packet in the last second.
func receiving() int {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	now, n := time.Now().UnixNano(), 0
	for _, at := range lastPacket {
		if now-at.Load() < int64(time.Second) {
			n++
		}
	}
	return n
}

type nodeStats struct {
	Viewers    int     `json:"viewers"`
	Dropped    uint64  `json:"dropped_packets"`
	SentBytes  uint64  `json:"sent_bytes"`
	Resent     uint64  `json:"resent_packets"`
	CPUSeconds float64 `json:"cpu_seconds"`
	HeapMB     float64 `json:"heap_mb"`
	Goroutines int     `json:"goroutines"`
}

var adminToken string

func fetchStats(url string) (nodeStats, error) {
	var s nodeStats
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return s, err
	}
	if adminToken != "" {
		req.Header.Set("Authorization", "Bearer "+adminToken)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return s, err
	}
	defer res.Body.Close()
	return s, json.NewDecoder(res.Body).Decode(&s)
}

func cpuSeconds() float64 {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()).Seconds()
}

func percentiles(w *window) (p50, p99, pmax int) {
	var total uint64
	for i := range w.latency {
		total += w.latency[i].Load()
	}
	var seen uint64
	p50, p99 = -1, -1
	for i := range w.latency {
		n := w.latency[i].Load()
		if n == 0 {
			continue
		}
		seen += n
		pmax = i
		if p50 < 0 && seen*2 >= total {
			p50 = i
		}
		if p99 < 0 && seen*100 >= total*99 {
			p99 = i
		}
	}
	return max(p50, 0), max(p99, 0), pmax
}

// topLayerShare is the percentage of video streams currently on the top
// layer. Below 100 it means the node judged some viewers' links too slow, or
// has not finished raising them.
func topLayerShare(top int) float64 {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	n, on := 0, 0
	for _, s := range streams {
		if l := s.Load(); l >= 0 {
			n++
			if int(l) == top {
				on++
			}
		}
	}
	if n == 0 {
		return 0
	}
	return 100 * float64(on) / float64(n)
}

// startViewer connects one viewer and leaves it running. It keeps as little
// state as it can: at thousands of viewers the generator's own cost matters.
func startViewer(api *webrtc.API, url string, slots int) error {
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return err
	}
	recv := webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionRecvonly}
	for i := 0; i < slots; i++ {
		pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio, recv)
		pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, recv)
	}
	if _, err := pc.CreateDataChannel("yelken", nil); err != nil {
		pc.Close()
		return err
	}
	var once, gone sync.Once
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		switch s {
		case webrtc.PeerConnectionStateConnected:
			once.Do(func() { connected.Add(1) })
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateDisconnected:
			// The edge is gone. Like the bundled player, go back to the
			// router, which will pick another.
			gone.Do(func() {
				connected.Add(-1)
				pc.Close()
				go func() {
					for {
						time.Sleep(500 * time.Millisecond)
						if startViewer(api, url, slots) == nil {
							reconnected.Add(1)
							return
						}
					}
				}()
			})
		}
	})
	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if remote.Kind() == webrtc.RTPCodecTypeVideo {
			readVideo(remote)
		} else {
			readAudio(remote)
		}
	})
	offer, err := synth.Offer(pc)
	if err != nil {
		pc.Close()
		return err
	}
	answer, _, status, err := synth.Exchange(url, offer)
	if err == nil && status != http.StatusCreated {
		err = fmt.Errorf("WHEP status %d", status)
	}
	if err == nil {
		err = pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer})
	}
	if err != nil {
		pc.Close()
	}
	return err
}

func readAudio(remote *webrtc.TrackRemote) {
	buf := make([]byte, 1500)
	for {
		n, _, err := remote.Read(buf)
		if err != nil {
			return
		}
		current.Load().bytes.Add(uint64(n))
	}
}

func readVideo(remote *webrtc.TrackRemote) {
	layer := &atomic.Int32{}
	layer.Store(-1)
	seenAt := &atomic.Int64{}
	streamsMu.Lock()
	streams = append(streams, layer)
	lastPacket = append(lastPacket, seenAt)
	streamsMu.Unlock()

	buf := make([]byte, 1500)
	var h rtp.Header
	var started bool
	var newest uint16
	var lastAt int64
	for {
		n, _, err := remote.Read(buf)
		if err != nil {
			return
		}
		used, err := h.Unmarshal(buf[:n])
		if err != nil {
			continue
		}
		now := time.Now().UnixNano()
		w := current.Load()
		w.bytes.Add(uint64(n))
		w.video.Add(1)
		if lastAt != 0 && now-lastAt > int64(stallGap) {
			w.stalls.Add(1)
		}
		lastAt = now
		seenAt.Store(now)

		seq := h.SequenceNumber
		switch {
		case !started:
			started, newest = true, seq
		case media.SeqNewer(seq, newest):
			w.lost.Add(int64(seq - newest - 1))
			newest = seq
		default:
			w.recovered.Add(1)
		}

		if info, ok := synth.ParseVideo(buf[used:n]); ok {
			layer.Store(int32(info.Layer))
			ms := (now - info.SentAt) / int64(time.Millisecond)
			w.latency[min(max(ms, 0), latencyBuckets-1)].Add(1)
		}
	}
}

func ints(s string) []int {
	var out []int
	for _, f := range strings.Split(s, ",") {
		v, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			fmt.Fprintf(os.Stderr, "bad number %q\n", f)
			os.Exit(2)
		}
		out = append(out, v)
	}
	return out
}
