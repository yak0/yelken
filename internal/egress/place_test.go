package egress

import (
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"testing"

	"github.com/pion/webrtc/v4"

	"yelken/internal/hub"
)

// posRec notes each publisher's position in the channel.
type posRec struct{ pos map[string]int }

func (p *posRec) TrackAdded(t *hub.Track, idx int)   { p.pos[t.Info.Publisher] = idx }
func (p *posRec) TrackRemoved(t *hub.Track, idx int) {}

// mkViewer builds a viewer with the given numbers of audio and video slots
// and nothing behind them: enough for placement, which is all that is under
// test here.
func mkViewer(t *testing.T, ch *hub.Channel, audio, video int) *Viewer {
	n := max(audio, video)
	v := &Viewer{ch: ch, slots: make([]slot, n), owners: make([]string, n), positions: make([]int, n),
		notify: make(chan struct{}, 1), stop: make(chan struct{})}
	for i := range v.slots {
		if i < audio {
			l, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000}, "audio", "s")
			v.slots[i].audio = newDowntrack(hub.Audio, l, 48000, &Totals{})
		}
		if i < video {
			l, _ := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000}, "video", "s")
			v.slots[i].video = newDowntrack(hub.Video, l, 90000, &Totals{})
		}
	}
	return v
}

// shown is the set of publishers a viewer has bound.
func shown(v *Viewer) map[string]bool {
	out := map[string]bool{}
	for _, s := range v.slots {
		for _, d := range []*Downtrack{s.audio, s.video} {
			if d != nil {
				if t, _, _, _ := d.State(); t != nil {
					out[t.Info.Publisher] = true
				}
			}
		}
	}
	return out
}

// check looks for a broken placement: a publisher in two slots, a slot owned
// with nothing in it, a free slot while tracks wait, a track that is neither
// shown nor waiting, a publisher kept out of its own slot.
func check(v *Viewer, ch *hub.Channel, rec *posRec, sym bool) (bad string) {
	seen := map[string]int{}
	free := 0
	bound := map[*hub.Track]bool{}
	for j, o := range v.owners {
		nb := 0
		for _, d := range []*Downtrack{v.slots[j].audio, v.slots[j].video} {
			if d == nil {
				continue
			}
			if tr, _, _, _ := d.State(); tr != nil {
				nb++
				bound[tr] = true
				if tr.Info.Publisher != o {
					return fmt.Sprintf("slot %d owner %q but bound track of %q", j, o, tr.Info.Publisher)
				}
			}
		}
		if o == "" {
			free++
			continue
		}
		if nb == 0 {
			return fmt.Sprintf("slot %d owned by %q with nothing bound", j, o)
		}
		if _, dup := seen[o]; dup {
			return fmt.Sprintf("publisher %q in two slots", o)
		}
		seen[o] = j
	}
	if free > 0 && len(v.waiting) > 0 {
		return fmt.Sprintf("free slot while %d waiting", len(v.waiting))
	}
	wait := map[*hub.Track]bool{}
	for _, w := range v.waiting {
		wait[w.t] = true
	}
	cur := map[*hub.Track]bool{}
	for _, tr := range ch.Tracks() {
		cur[tr] = true
		mism := tr.Info.Mime == "video/H264"
		if bound[tr] && wait[tr] {
			return "track both bound and waiting"
		}
		if !bound[tr] && !wait[tr] && sym && !mism {
			return fmt.Sprintf("track %s neither bound nor waiting", tr.Info.ID)
		}
		if p := rec.pos[tr.Info.Publisher]; sym && !mism && p < len(v.owners) {
			if j, ok := seen[tr.Info.Publisher]; !ok || j != p {
				return fmt.Sprintf("publisher %s pos %d not in own slot (in %d ok=%v)", tr.Info.Publisher, p, j, ok)
			}
		}
		if _, ok := seen[tr.Info.Publisher]; ok && wait[tr] {
			return fmt.Sprintf("publisher %s holds a slot but track %s waits", tr.Info.Publisher, tr.Info.ID)
		}
	}
	for tr := range bound {
		if !cur[tr] {
			return "bound track not in channel"
		}
	}
	for tr := range wait {
		if !cur[tr] {
			return "waiting track not in channel"
		}
	}
	return ""
}

// Random histories of publishers adding and removing tracks, reconnecting,
// and viewers of every shape coming and going. After every step each
// viewer's placement must be sound, nothing may be left attached to a viewer
// that has gone, and a viewer that has watched the whole history must show
// the same publishers as one that joins at that moment.
//
// It runs twice: with viewers that have a video slot for every audio slot,
// and with lopsided viewers and publishers in a codec the viewer cannot
// take, where only soundness is checked.
func TestPlacementModel(t *testing.T) {
	seeds := int64(400)
	if testing.Short() {
		seeds = 60
	}
	quiet := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(quiet)
	for _, sym := range []bool{true, false} {
		runs := 0
		for seed := int64(0); seed < seeds; seed++ {
			rng := rand.New(rand.NewSource(seed))
			pool := hub.NewPool(1, 16)
			h := hub.New(pool)
			ch := h.Get("c")
			rec := &posRec{pos: map[string]int{}}
			ch.Subscribe(rec)
			var viewers []*Viewer
			type pub struct {
				name   string
				anon   bool
				tracks map[hub.Kind]*hub.Track
				mism   bool
			}
			pubs := map[string]*pub{}
			var log []string
			names := []string{"a", "b", "c", "d", "e", "f"}
			fail := false
			for step := 0; step < 60 && !fail; step++ {
				switch op := rng.Intn(10); {
				case op < 4: // add a track
					name := names[rng.Intn(len(names))]
					p := pubs[name]
					if p == nil {
						p = &pub{name: name, anon: rng.Intn(3) == 0, tracks: map[hub.Kind]*hub.Track{}, mism: !sym && rng.Intn(4) == 0}
						pubs[name] = p
					}
					kind := []hub.Kind{hub.Audio, hub.Video}[rng.Intn(2)]
					mime := "audio/opus"
					if kind == hub.Video {
						mime = "video/VP8"
						if p.mism {
							mime = "video/H264"
						}
					}
					tr := hub.NewTrack(hub.TrackInfo{ID: name + "/" + string(kind), Publisher: name, Kind: kind, Mime: mime, Anon: p.anon}, true, nopSource{}, pool)
					p.tracks[kind] = tr
					log = append(log, "add "+tr.Info.ID)
					ch.AddTrack(tr)
				case op < 7: // remove a track
					name := names[rng.Intn(len(names))]
					if p := pubs[name]; p != nil {
						for k, tr := range p.tracks {
							log = append(log, "rm "+tr.Info.ID)
							ch.RemoveTrack(tr)
							delete(p.tracks, k)
							break
						}
						if len(p.tracks) == 0 {
							delete(pubs, name)
						}
					}
				case op < 9:
					a, vd := 1+rng.Intn(3), 0
					vd = a
					if !sym {
						a, vd = rng.Intn(4), rng.Intn(4)
						if a+vd == 0 {
							a = 1
						}
					}
					v := mkViewer(t, ch, a, vd)
					log = append(log, fmt.Sprintf("sub a=%d v=%d", a, vd))
					ch.Subscribe(v)
					viewers = append(viewers, v)
				default:
					if len(viewers) > 0 {
						i := rng.Intn(len(viewers))
						v := viewers[i]
						viewers = append(viewers[:i], viewers[i+1:]...)
						log = append(log, fmt.Sprintf("unsub %d", i))
						v.closed = true
						ch.Unsubscribe(v)
						for j, s := range v.slots {
							for _, d := range []*Downtrack{s.audio, s.video} {
								if d != nil {
									if tr, _, _, _ := d.State(); tr != nil {
										t.Errorf("sym=%v seed %d: slot %d still bound after unsubscribe\n%v", sym, seed, j, log)
										fail = true
									}
								}
							}
						}
						if len(v.waiting) != 0 {
							t.Errorf("sym=%v seed %d: waiting left after unsubscribe", sym, seed)
							fail = true
						}
					}
				}
				want := 0
				for _, v := range viewers {
					if bad := check(v, ch, rec, sym); bad != "" {
						t.Errorf("sym=%v seed %d step %d: %s\nowners=%v positions=%v pos=%v\n%v", sym, seed, step, bad, v.owners, v.positions, rec.pos, log)
						fail = true
						break
					}
					want += len(func() []int {
						var n []int
						for _, s := range v.slots {
							for _, d := range []*Downtrack{s.audio, s.video} {
								if d != nil {
									if tr, _, _, _ := d.State(); tr != nil {
										n = append(n, 1)
									}
								}
							}
						}
						return n
					}())
				}
				got := 0
				for _, tr := range ch.Tracks() {
					got += tr.SinkCount()
				}
				if got != want && !fail {
					t.Errorf("sym=%v seed %d step %d: %d sinks attached, %d bound\n%v", sym, seed, step, got, want, log)
					fail = true
				}
				// The same publishers as a viewer joining now.
				if sym && !fail {
					for _, v := range viewers {
						f := mkViewer(t, ch, len(v.slots), len(v.slots))
						ch.Subscribe(f)
						a, b := fmt.Sprint(shown(v)), fmt.Sprint(shown(f))
						f.closed = true
						ch.Unsubscribe(f)
						runs++
						if a != b {
							t.Errorf("seed %d step %d: a viewer who watched it all shows %s, one joining now shows %s\nowners=%v positions=%v\n%v", seed, step, a, b, v.owners, rec.pos, log)
							fail = true
							break
						}
					}
				}
			}
			pool.Close()
			if fail {
				break
			}
		}
		if sym && runs < 1000 {
			t.Errorf("only %d comparisons with a fresh viewer; the model did not exercise much", runs)
		}
	}
}
