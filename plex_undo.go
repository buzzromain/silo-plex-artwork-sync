package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
)

// Undo log for artwork written to Plex. Before the first write to an item and
// type, the plugin records which Plex artwork candidate was selected. Reverting
// selects that candidate again (or deletes the upload when there was none).
const undoShards = 32

type undoRecord struct {
	Section   string      `json:"section,omitempty"`
	Library   string      `json:"library,omitempty"`
	PlexKey   string      `json:"plex_key"`
	Type      ArtworkType `json:"type"`
	Season    int         `json:"season,omitempty"`
	Previous  string      `json:"previous,omitempty"`
	WrittenAt string      `json:"written_at"`
}

type undoStore struct {
	mu     sync.Mutex
	io     stateIO
	shards [undoShards]map[string]*undoRecord
	dirty  [undoShards]bool
}

func loadUndo(ctx context.Context, io stateIO) (*undoStore, error) {
	u := &undoStore{io: io}
	for i := range undoShards {
		u.shards[i] = map[string]*undoRecord{}
		data, found, err := io.ReadInstanceState(ctx, fmt.Sprintf("undo/%02d", i))
		if err != nil {
			return nil, err
		}
		if found && len(data) > 0 {
			if err := json.Unmarshal(data, &u.shards[i]); err != nil {
				return nil, err
			}
		}
	}
	return u, nil
}

func undoKeyFor(j outboundJob) string {
	return sectionID(j.Item.Section) + "/" + j.PlexKey + "/" + string(j.Type) + "/" + strconv.Itoa(j.Season)
}

// ensure records the pre-write selection only once: a later write to the same
// item and type keeps the original value, so revert goes back to the state
// before this plugin first touched it.
func (u *undoStore) ensure(key string, rec undoRecord) {
	u.mu.Lock()
	defer u.mu.Unlock()
	i := shardOf(key, undoShards)
	if _, exists := u.shards[i][key]; exists {
		return
	}
	u.shards[i][key] = &rec
	u.dirty[i] = true
}

func (u *undoStore) delete(key string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	i := shardOf(key, undoShards)
	if _, ok := u.shards[i][key]; ok {
		delete(u.shards[i], key)
		u.dirty[i] = true
	}
}

func (u *undoStore) all() []undoRecord {
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []undoRecord
	for i := range undoShards {
		for _, rec := range u.shards[i] {
			out = append(out, *rec)
		}
	}
	return out
}

func (u *undoStore) flush(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	for i := range undoShards {
		if !u.dirty[i] {
			continue
		}
		data, err := json.Marshal(u.shards[i])
		if err != nil {
			return err
		}
		if err := u.io.WriteInstanceState(ctx, fmt.Sprintf("undo/%02d", i), data); err != nil {
			return err
		}
		u.dirty[i] = false
	}
	return nil
}

// captureUndo records the current Plex artwork for every job that is about to
// be written. A job whose previous artwork cannot be read is dropped: the
// plugin never overwrites what it cannot restore.
func (s *syncer) captureUndo(ctx context.Context, jobs []outboundJob) []outboundJob {
	if s.undo == nil {
		s.addError("Plex undo log is unavailable, so no artwork was written to Plex")
		return nil
	}
	var mu sync.Mutex
	var viable []outboundJob
	work := make(chan outboundJob)
	var wg sync.WaitGroup
	for range posterWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range work {
				prev, err := s.plexW.SelectedArtworkKey(ctx, j.PlexKey, j.Type)
				if err != nil {
					s.addError("%s: record the previous Plex artwork: %v", j.Item.Title, err)
					s.recordOutbound(Change{Media: j.Item.Title, Library: j.Item.Section.Title,
						ArtworkType: string(j.Type), Season: j.Season, SiloItem: j.Item.ContentID,
						Status: ChangeError, Action: "skip",
						Limitation: "could not record the previous Plex artwork, so the write was skipped"})
					continue
				}
				s.undo.ensure(undoKeyFor(j), undoRecord{
					Section: sectionID(j.Item.Section), Library: j.Item.Section.Title,
					PlexKey: j.PlexKey, Type: j.Type, Season: j.Season,
					Previous: prev, WrittenAt: nowRFC3339(),
				})
				mu.Lock()
				viable = append(viable, j)
				mu.Unlock()
			}
		}()
	}
	for _, j := range jobs {
		if ctx.Err() != nil {
			break
		}
		select {
		case work <- j:
		case <-ctx.Done():
		}
	}
	close(work)
	wg.Wait()
	return viable
}

type undoOption struct {
	ID    string
	Title string
	Count int
}

// undoOptions groups the undo log by Plex library for the status page.
func undoOptions(ctx context.Context, io stateIO) ([]undoOption, int, error) {
	u, err := loadUndo(ctx, io)
	if err != nil {
		return nil, 0, err
	}
	counts := map[string]int{}
	titles := map[string]string{}
	total := 0
	for _, rec := range u.all() {
		if rec.Section == "" {
			continue
		}
		counts[rec.Section]++
		titles[rec.Section] = rec.Library
		total++
	}
	ids := make([]string, 0, len(counts))
	for id := range counts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]undoOption, 0, len(ids))
	for _, id := range ids {
		title := titles[id]
		if title == "" {
			title = "library " + id
		}
		out = append(out, undoOption{ID: id, Title: title, Count: counts[id]})
	}
	return out, total, nil
}

// restorePlexArtwork reverts the recorded writes for the chosen libraries.
func (p *plugin) restorePlexArtwork(ctx context.Context, sections map[string]bool) (*runSummary, error) {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return nil, errBusy
	}
	p.running = true
	p.mode = "revert-plex"
	ctx = p.withStop(ctx)
	cfg := p.cfg
	p.mu.Unlock()
	p.prog.start()

	summary := &runSummary{StartedAt: nowRFC3339(), Trigger: "revert Plex artwork"}
	err := func() error {
		if err := cfg.validate(); err != nil {
			return err
		}
		host := sdkruntime.Host()
		if host == nil {
			return fmt.Errorf("Silo host connection is not ready yet; try again in a moment")
		}
		undo, err := loadUndo(ctx, host)
		if err != nil {
			return err
		}
		var records []struct {
			key string
			rec undoRecord
		}
		for key, rec := range undoByKey(undo) {
			if len(sections) > 0 && !sections[rec.Section] {
				continue
			}
			records = append(records, struct {
				key string
				rec undoRecord
			}{key: key, rec: rec})
		}
		p.prog.set("Restoring Plex artwork", len(records))
		writer := newPlexWriter(cfg.PlexURL, cfg.PlexToken)
		var sumMu sync.Mutex
		work := make(chan struct {
			key string
			rec undoRecord
		})
		var wg sync.WaitGroup
		for range posterWorkers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for item := range work {
					err := writer.RestoreArtwork(ctx, item.rec.PlexKey, item.rec.Type, item.rec.Previous)
					p.prog.add(1)
					if err != nil {
						if strings.Contains(err.Error(), "HTTP 404") {
							// The item is gone from Plex; there is nothing left to restore.
							undo.delete(item.key)
							continue
						}
						sumMu.Lock()
						summary.ErrorCount++
						if len(summary.Errors) < maxErrorMessages {
							summary.Errors = append(summary.Errors, fmt.Sprintf("%s %s: %v", item.rec.PlexKey, item.rec.Type, err))
						}
						sumMu.Unlock()
						continue
					}
					undo.delete(item.key)
					sumMu.Lock()
					summary.PlexArtworkReverted++
					sumMu.Unlock()
				}
			}()
		}
		for _, item := range records {
			if ctx.Err() != nil {
				break
			}
			select {
			case work <- item:
			case <-ctx.Done():
			}
		}
		close(work)
		wg.Wait()
		flushCtx, flushCancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer flushCancel()
		if err := undo.flush(flushCtx); err != nil {
			return err
		}
		return ctx.Err()
	}()

	cancelled := p.endStop()
	summary.FinishedAt = nowRFC3339()
	if cancelled {
		summary.Cancelled = true
		if summary.Note == "" {
			summary.Note = "Cancelled from the status page. Artwork restored before that was kept."
		}
	}
	p.mu.Lock()
	p.running = false
	p.lastRun = summary
	p.mu.Unlock()
	return summary, err
}

func undoByKey(u *undoStore) map[string]undoRecord {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := map[string]undoRecord{}
	for i := range undoShards {
		for key, rec := range u.shards[i] {
			out[key] = *rec
		}
	}
	return out
}
