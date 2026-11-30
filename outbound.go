package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// linkStore records what each side held when the two were last in step. It is
// separate from the Plex -> Silo change-detection state, so switching
// directions does not corrupt either one.
const linkShards = 16

type linkState struct {
	Plex        string `json:"plex,omitempty"`
	Silo        string `json:"silo,omitempty"`
	SiloUnknown bool   `json:"silo_unknown,omitempty"`
}

type linkStore struct {
	mu     sync.Mutex
	io     stateIO
	shards [linkShards]map[string]*linkState
	dirty  [linkShards]bool
}

func loadLinks(ctx context.Context, io stateIO) (*linkStore, error) {
	l := &linkStore{io: io}
	for i := range linkShards {
		l.shards[i] = map[string]*linkState{}
		data, found, err := io.ReadInstanceState(ctx, fmt.Sprintf("links/%02d", i))
		if err != nil {
			return nil, err
		}
		if found && len(data) > 0 {
			if err := json.Unmarshal(data, &l.shards[i]); err != nil {
				return nil, err
			}
		}
	}
	return l, nil
}

func (l *linkStore) get(key string) *linkState {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.shards[shardOf(key, linkShards)][key]
	if st == nil {
		return nil
	}
	copied := *st
	return &copied
}

func (l *linkStore) set(key string, st linkState) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	i := shardOf(key, linkShards)
	l.shards[i][key] = &st
	l.dirty[i] = true
}

func (l *linkStore) flush(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range linkShards {
		if !l.dirty[i] {
			continue
		}
		data, err := json.Marshal(l.shards[i])
		if err != nil {
			return err
		}
		if err := l.io.WriteInstanceState(ctx, fmt.Sprintf("links/%02d", i), data); err != nil {
			return err
		}
		l.dirty[i] = false
	}
	return nil
}

func linkKeyFor(contentID string, t ArtworkType, season int) string {
	if t == ArtSeasonPoster {
		return contentID + "/season/" + strconv.Itoa(season)
	}
	return contentID + "/" + string(t)
}

// plexWriteSignature identifies the exact scope a user approved for Plex
// writes. Changing the direction, libraries, artwork types or conflict policy
// invalidates the approval and asks for a new reviewed preview.
func plexWriteSignature(cfg Config, libraryIDs []string) string {
	types := make([]string, 0, 4)
	if !cfg.NoPosters {
		types = append(types, "poster")
	}
	if cfg.SyncBackdrops {
		types = append(types, "backdrop")
	}
	if cfg.SyncLogos {
		types = append(types, "logo")
	}
	if cfg.SyncSeasonPosters {
		types = append(types, "season_poster")
	}
	ids := append([]string(nil), libraryIDs...)
	if len(ids) == 0 {
		ids = append(ids, cfg.PlexLibraries...)
	}
	sort.Strings(ids)
	return cfg.Direction() + "|" + strings.TrimRight(cfg.PlexURL, "/") + "|" + strings.Join(ids, ",") + "|" +
		strings.Join(types, ",") + "|" + cfg.ConflictPolicy
}

// outboundItem is one Silo item paired with the Plex copy whose artwork wins.
type outboundItem struct {
	ContentID string
	Title     string
	MediaType string
	Section   plexSection
	PlexKey   string
	PlexItem  plexItem
	SiloLib   string
}

type outboundJob struct {
	Item        outboundItem
	Type        ArtworkType
	Season      int
	PlexKey     string
	ShowPlexKey string
	PlexPath    string
	LinkKey     string
	Silo        siloArtRef
}

func (s *syncer) outboundItems(cands []posterCandidate) []outboundItem {
	winners := s.winners(cands)
	out := make([]outboundItem, 0, len(winners))
	for _, c := range winners {
		if c.job.contentID == "" {
			continue
		}
		out = append(out, outboundItem{
			ContentID: c.job.contentID,
			Title:     itemLabel(c.job.item),
			MediaType: c.job.mediaType,
			Section:   c.sec,
			PlexKey:   c.job.item.RatingKey,
			PlexItem:  c.job.item,
			SiloLib:   c.job.siloLib,
		})
	}
	return out
}

// syncOutbound plans and applies Silo -> Plex artwork changes.
func (s *syncer) syncOutbound(ctx context.Context, cands []posterCandidate) error {
	if !s.cfg.WritesToPlex() {
		return nil
	}
	items := s.outboundItems(cands)
	if len(items) == 0 {
		return nil
	}
	s.progress.set("Reading Silo artwork", len(items))
	sets, err := s.collectSiloArtwork(ctx, items)
	if err != nil {
		s.addError("read Silo artwork: %v", err)
		s.recordOutbound(Change{Status: ChangeError, Action: "skip", Limitation: err.Error()})
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	jobs := s.planOutbound(ctx, items, sets)
	return s.applyOutbound(ctx, jobs)
}

func (s *syncer) planOutbound(ctx context.Context, items []outboundItem, sets map[string]*siloArtSet) []outboundJob {
	var jobs []outboundJob
	addJob := func(it outboundItem, t ArtworkType, season int, plexKey, showKey, plexPath string, ref siloArtRef) {
		s.planOutboundChange(it, t, season, plexKey, showKey, plexPath, ref, &jobs)
	}
	for _, it := range items {
		set := sets[it.ContentID]
		if set == nil {
			continue
		}
		if !s.cfg.NoPosters {
			addJob(it, ArtPoster, 0, it.PlexKey, it.PlexKey, it.PlexItem.Thumb, set.Poster)
		}
		if s.cfg.SyncBackdrops {
			addJob(it, ArtBackdrop, 0, it.PlexKey, it.PlexKey, it.PlexItem.Art, set.Backdrop)
		}
		if s.cfg.SyncLogos {
			path := ""
			if p, ok := s.selectedLogo(ctx, it.Section, it.PlexItem); ok {
				path = p
			}
			addJob(it, ArtLogo, 0, it.PlexKey, it.PlexKey, path, set.Logo)
		}
	}
	if s.cfg.SyncSeasonPosters {
		for _, it := range items {
			if it.MediaType != "tv" {
				continue
			}
			set := sets[it.ContentID]
			if set == nil || len(set.Seasons) == 0 {
				continue
			}
			seasons, err := s.plex.Seasons(ctx, it.PlexKey)
			if err != nil {
				s.artworkError(ArtSeasonPoster, "%s: read Plex seasons: %v", it.Title, err)
				continue
			}
			byNumber := map[int]plexItem{}
			for _, se := range seasons {
				if se.Index != nil {
					byNumber[*se.Index] = se
				}
			}
			numbers := make([]int, 0, len(set.Seasons))
			for n := range set.Seasons {
				numbers = append(numbers, n)
			}
			sort.Ints(numbers)
			for _, n := range numbers {
				se, ok := byNumber[n]
				if !ok {
					s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title,
						ArtworkType: string(ArtSeasonPoster), Season: n, SiloItem: it.ContentID,
						Status: ChangeMissingSource, Action: "skip",
						Reason: "Plex has no season with this number"})
					continue
				}
				addJob(it, ArtSeasonPoster, n, se.RatingKey, it.PlexKey, se.Thumb, set.Seasons[n])
			}
		}
	}
	return jobs
}

// planOutboundChange decides whether one artwork type moves from Silo to Plex.
func (s *syncer) planOutboundChange(it outboundItem, t ArtworkType, season int, plexKey, showKey, plexPath string, ref siloArtRef, jobs *[]outboundJob) {
	linkKey := linkKeyFor(it.ContentID, t, season)
	label := artworkTypeLabel(string(t))
	if ref.Ref == "" || ref.URL == "" {
		s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
			Season: season, SiloItem: it.ContentID, Status: ChangeMissingSource, Action: "skip",
			Reason: "Silo has no " + label + " for this item"})
		return
	}
	link := s.links.get(linkKey)
	if link != nil && link.SiloUnknown {
		// Silo was just written from Plex; adopt the artwork it now serves
		// instead of treating the upload as a new Silo change.
		s.links.set(linkKey, linkState{Plex: link.Plex, Silo: ref.Ref})
		link = s.links.get(linkKey)
	}
	if s.cfg.Direction() != directionBoth && link != nil && link.Silo == ref.Ref {
		s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
			Season: season, SiloItem: it.ContentID, Status: ChangeUnchanged, Action: "keep",
			Reason: label + " already matches Plex"})
		return
	}
	status, action, reason := ChangeWouldUpload, "upload", "no "+label+" has been written to Plex yet"
	if link != nil && link.Silo != "" {
		status, action, reason = ChangeWouldReplace, "replace", label+" changed in Silo"
	}

	if s.cfg.Direction() == directionBoth {
		plexChanged := link == nil || link.Plex != plexPath
		siloChanged := link == nil || link.Silo != ref.Ref
		switch {
		case !plexChanged && !siloChanged:
			s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
				Season: season, SiloItem: it.ContentID, Status: ChangeUnchanged, Action: "keep",
				Reason: label + " already matches Plex"})
			return
		case plexChanged && !siloChanged:
			s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
				Season: season, SiloItem: it.ContentID, Status: ChangeSkipped, Action: "skip",
				Reason: "Plex changed; the Plex → Silo direction handles this artwork"})
			return
		case plexChanged && siloChanged:
			conflict := "both sides changed since the last sync"
			switch normalizeConflictPolicy(s.cfg.ConflictPolicy) {
			case conflictPreferPlex:
				s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
					Season: season, SiloItem: it.ContentID, Status: ChangeConflict, Action: "skip",
					Reason: "Plex wins under prefer_plex", Conflict: conflict})
				return
			case conflictSkip:
				s.suppressInboundKey(outboundInboundKey(it, t, season))
				s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
					Season: season, SiloItem: it.ContentID, Status: ChangeConflict, Action: "skip",
					Reason: "left unchanged under the skip policy", Conflict: conflict})
				return
			}
			s.suppressInboundKey(outboundInboundKey(it, t, season))
			status, action, reason = ChangeWouldReplace, "replace", "Silo wins under prefer_silo"
			if link == nil || link.Silo == "" {
				status = ChangeWouldUpload
			}
			reason = "Silo wins under prefer_silo"
		}
	}

	if !s.cfg.DryRun && !s.allowPlexWrites {
		s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
			Season: season, SiloItem: it.ContentID, Status: ChangeSkipped, Action: "skip",
			Reason: "Plex writes need a reviewed preview and explicit confirmation on the status page"})
		return
	}
	s.recordOutbound(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(t),
		Season: season, SiloItem: it.ContentID, Status: status, Action: action, Reason: reason,
		Before: plexPath, After: ref.Ref})
	s.addOutboundCount(t)
	*jobs = append(*jobs, outboundJob{Item: it, Type: t, Season: season, PlexKey: plexKey,
		ShowPlexKey: showKey, PlexPath: plexPath, LinkKey: linkKey, Silo: ref})
}

func (s *syncer) recordOutbound(c Change) {
	if s.rec == nil {
		return
	}
	c.Direction = directionSiloToPlex
	if c.Source == "" {
		c.Source = "Silo"
	}
	if c.Target == "" {
		c.Target = "Plex"
	}
	s.rec.add(c)
}

func (s *syncer) addOutboundCount(t ArtworkType) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch t {
	case ArtPoster:
		s.summary.PostersToPlex++
	case ArtBackdrop:
		s.summary.BackdropsToPlex++
	case ArtLogo:
		s.summary.LogosToPlex++
	case ArtSeasonPoster:
		s.summary.SeasonPostersToPlex++
	}
}

func (s *syncer) suppressInboundKey(key string) {
	s.suppressMu.Lock()
	defer s.suppressMu.Unlock()
	if s.suppressInbound == nil {
		s.suppressInbound = map[string]bool{}
	}
	s.suppressInbound[key] = true
}

func (s *syncer) inboundSuppressed(key string) bool {
	s.suppressMu.Lock()
	defer s.suppressMu.Unlock()
	return s.suppressInbound[key]
}

// outboundInboundKey is the state key the inbound planner uses for the same
// artwork, so a conflict policy can tell it to leave the item alone.
func outboundInboundKey(it outboundItem, t ArtworkType, season int) string {
	switch t {
	case ArtPoster:
		return posterKey(it.Section, it.PlexKey)
	case ArtSeasonPoster:
		return seasonKey(it.Section, it.PlexKey, season)
	}
	return artworkKey(it.Section, it.PlexKey, t)
}

func (s *syncer) applyOutbound(ctx context.Context, jobs []outboundJob) error {
	if s.cfg.DryRun || len(jobs) == 0 {
		return nil
	}
	jobs = s.captureUndo(ctx, jobs)
	if len(jobs) == 0 {
		return nil
	}
	if err := s.undo.flush(ctx); err != nil {
		return fmt.Errorf("save Plex undo log: %w", err)
	}
	s.progress.set("Writing artwork to Plex", len(jobs))
	work := make(chan outboundJob)
	var wg sync.WaitGroup
	for range posterWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range work {
				err := s.applyOutboundJob(ctx, j)
				s.progress.add(1)
				if err != nil {
					s.addError("%s %s: %v", j.Item.Title, j.Type, err)
					s.recordOutbound(Change{Media: j.Item.Title, Library: j.Item.Section.Title,
						ArtworkType: string(j.Type), Season: j.Season, SiloItem: j.Item.ContentID,
						Status: ChangeError, Action: "skip", Limitation: err.Error()})
				}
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
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.links.flush(ctx)
}

func (s *syncer) applyOutboundJob(ctx context.Context, j outboundJob) error {
	data, err := s.silo.FetchImage(ctx, j.Silo.URL)
	if err != nil {
		return err
	}
	data, err = fitArtwork(j.Type, data)
	if err != nil {
		return err
	}
	if err := s.plexW.UploadArtwork(ctx, j.PlexKey, j.Type, data); err != nil {
		return err
	}
	newPath, err := s.currentPlexPath(ctx, j.PlexKey, j.Type)
	if err != nil {
		s.addError("%s: read Plex artwork after upload: %v", j.Item.Title, err)
	}
	s.links.set(j.LinkKey, linkState{Plex: newPath, Silo: j.Silo.Ref})
	if s.cfg.Direction() == directionBoth {
		s.adoptOutboundForInbound(j, newPath, data)
	}
	s.log("artwork written to Plex", "artwork_type", string(j.Type), "title", j.Item.Title,
		"silo_item", j.Item.ContentID, "plex_rating_key", j.PlexKey, "status", "applied")
	return nil
}

func (s *syncer) currentPlexPath(ctx context.Context, ratingKey string, t ArtworkType) (string, error) {
	it, found, err := s.plex.Item(ctx, ratingKey)
	if err != nil || !found {
		return "", err
	}
	switch t {
	case ArtPoster, ArtSeasonPoster:
		return it.Thumb, nil
	case ArtBackdrop:
		return it.Art, nil
	case ArtLogo:
		path, _ := it.clearLogo()
		if path == "" {
			path, _, err = s.plex.SelectedClearLogo(ctx, ratingKey)
		}
		return path, err
	}
	return "", nil
}

// adoptOutboundForInbound records the Plex artwork Plex now shows, so the
// Plex -> Silo direction does not push it straight back into Silo.
func (s *syncer) adoptOutboundForInbound(j outboundJob, newPath string, data []byte) {
	if newPath == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch j.Type {
	case ArtPoster:
		s.state.setPosterThumb(posterKey(j.Item.Section, j.PlexKey), newPath+"|"+j.Item.ContentID)
		return
	case ArtBackdrop, ArtLogo:
		fp := fingerprint(newPath, j.Item.ContentID)
		if fp == "" {
			fp = hashFingerprint(data, j.Item.ContentID)
		}
		s.state.setArtwork(artworkKey(j.Item.Section, j.PlexKey, j.Type), fp)
	case ArtSeasonPoster:
		fp := fingerprint(newPath, j.Item.ContentID)
		if fp == "" {
			fp = hashFingerprint(data, j.Item.ContentID)
		}
		s.state.setArtwork(seasonKey(j.Item.Section, j.ShowPlexKey, j.Season), fp)
	}
}
