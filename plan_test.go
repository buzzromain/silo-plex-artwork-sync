package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
)

// plan runs the normal sync pipeline with writes disabled and returns the
// recorded plan.
func (e *artEnv) plan(ctx context.Context, cfg Config) (*runSummary, *changeRecorder, error) {
	cfg.DryRun = true
	st, err := loadState(context.Background(), e.state)
	if err != nil {
		return nil, nil, err
	}
	rec := &changeRecorder{}
	sum := &runSummary{}
	s := &syncer{cfg: cfg, catalog: e.catalog, plex: newPlexClient(e.plexURL, "plex-token"),
		silo: newSiloClient(e.siloURL, "sa_admin"), state: st, log: func(string, ...any) {}, summary: sum, rec: rec}
	return sum, rec, s.run(ctx)
}

func countStatus(changes []Change, status ChangeStatus) int {
	n := 0
	for _, c := range changes {
		if c.Status == status {
			n++
		}
	}
	return n
}

func TestPreviewRecordsPlanWithoutWriting(t *testing.T) {
	e := newArtEnv(t)
	sum, rec, err := e.plan(context.Background(), allArtwork())
	if err != nil {
		t.Fatal(err)
	}
	if len(e.silo.uploads) != 0 {
		t.Fatalf("preview uploaded %+v", e.silo.uploads)
	}
	if len(e.state.m) != 0 {
		t.Fatalf("preview wrote sync state: %v", keysOf(e.state.m))
	}
	if sum.PostersApplied != 2 || sum.BackdropsApplied != 2 {
		t.Errorf("preview should report what it would do: %+v", sum)
	}
	changes, dropped := rec.snapshot()
	if dropped != 0 {
		t.Errorf("preview dropped %d changes", dropped)
	}
	if len(changes) == 0 {
		t.Fatal("preview recorded no changes")
	}
	for _, c := range changes {
		if c.Direction != directionPlexToSilo || c.Source != "Plex" || c.Target != "Silo" {
			t.Fatalf("change lacks direction or servers: %+v", c)
		}
	}
	for _, status := range []ChangeStatus{ChangeWouldUpload, ChangeMissingSource, ChangeSkipped} {
		if countStatus(changes, status) == 0 {
			t.Errorf("expected a %s change, got none", status)
		}
	}
	if countStatus(changes, ChangeWouldUpload) != 9 {
		t.Errorf("first preview should plan 9 uploads (2 posters, 2 backdrops, 2 logos, 3 seasons), got %d",
			countStatus(changes, ChangeWouldUpload))
	}
}

func TestPreviewAfterSyncReportsUnchanged(t *testing.T) {
	e := newArtEnv(t)
	e.run(t, allArtwork())
	e.silo.take()

	_, rec, err := e.plan(context.Background(), allArtwork())
	if err != nil {
		t.Fatal(err)
	}
	if len(e.silo.uploads) != 0 {
		t.Fatalf("preview after a sync uploaded %+v", e.silo.uploads)
	}
	changes, _ := rec.snapshot()
	if got := countStatus(changes, ChangeWouldUpload) + countStatus(changes, ChangeWouldReplace); got != 0 {
		t.Errorf("nothing changed, but the preview planned %d writes", got)
	}
	if countStatus(changes, ChangeUnchanged) == 0 {
		t.Errorf("preview should report unchanged artwork: %+v", changes)
	}
}

func TestPreviewPlansCollectionCreation(t *testing.T) {
	e := newArtEnv(t)
	e.plex.coll = map[string]any{"ratingKey": "900", "title": "Saga", "type": "collection",
		"thumb": "/library/metadata/900/thumb/1"}
	_, rec, err := e.plan(context.Background(), Config{SyncCollections: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(e.silo.uploads) != 0 || len(e.state.m) != 0 {
		t.Fatalf("preview wrote: uploads=%+v state=%v", e.silo.uploads, keysOf(e.state.m))
	}
	changes, _ := rec.snapshot()
	found := false
	for _, c := range changes {
		if c.ArtworkType == "collection" && c.Status == ChangeWouldUpload && c.Media == "Saga" {
			found = true
		}
	}
	if !found {
		t.Fatalf("preview did not plan the collection creation: %+v", changes)
	}
}

func TestDryRunKeepsStaleCollectionRecord(t *testing.T) {
	st, err := loadState(context.Background(), &memState{m: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	st.setCollection("u-mov/saga", &collectionRecord{SiloID: "gone", Title: "Saga"})
	st.dirtyC = [collectionShards]bool{}
	s := &syncer{cfg: Config{DryRun: true, DeleteRemoved: true}, state: st, summary: &runSummary{},
		log: func(string, ...any) {}, existing: map[string]*siloCollectionInfo{}}
	s.deleteRemovedCollections(context.Background(), map[string]bool{"u-mov": true}, map[string]bool{})
	if s.state.collection("u-mov/saga") == nil {
		t.Fatal("dry run removed a stale collection record from sync state")
	}
}

func TestPreviewThenSyncAppliesTheSamePlan(t *testing.T) {
	e := newArtEnv(t)
	_, rec, err := e.plan(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	changes, _ := rec.snapshot()
	want := 0
	for _, c := range changes {
		if c.Status.pending() {
			want++
		}
	}
	if want != 2 {
		t.Fatalf("preview planned %d poster writes, want 2: %+v", want, changes)
	}
	sum := e.run(t, Config{})
	uploads := e.silo.take()
	if sum.PostersApplied != want || len(uploads) != want {
		t.Fatalf("sync applied %d of %d planned writes (uploads %+v)", sum.PostersApplied, want, uploads)
	}
}

func TestSyncAfterPreviewUsesCurrentArtwork(t *testing.T) {
	e := newArtEnv(t)
	if _, _, err := e.plan(context.Background(), Config{}); err != nil {
		t.Fatal(err)
	}
	// Plex replaces the movie poster between the preview and the real run.
	e.plex.mu.Lock()
	e.plex.movie["thumb"] = "/library/metadata/10/thumb/999"
	e.plex.mu.Unlock()

	e.run(t, Config{})
	uploads := e.silo.take()
	if !hasUpload(uploads, "poster", "mv-1", "/library/metadata/10/thumb/999") {
		t.Fatalf("real run did not pick up the poster changed after the preview: %+v", uploads)
	}
	if hasUpload(uploads, "poster", "mv-1", "/library/metadata/10/thumb/100") {
		t.Errorf("real run applied the preview's stale poster")
	}
}

func TestPreviewMarksDuplicateLibrariesAsConflicts(t *testing.T) {
	e := newArtEnv(t)
	e.plex.movie4k = map[string]any{"ratingKey": "40", "title": "Film", "type": "movie",
		"thumb": "/library/metadata/40/thumb/1", "art": "/library/metadata/40/art/1",
		"Guid":  []map[string]string{{"id": "tmdb://100"}},
		"Media": []map[string]string{{"videoResolution": "4k"}}}
	_, rec, err := e.plan(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	changes, _ := rec.snapshot()
	var conflict *Change
	for i, c := range changes {
		if c.Status == ChangeConflict {
			conflict = &changes[i]
			break
		}
	}
	if conflict == nil {
		t.Fatalf("no conflict recorded for a title in two libraries: %+v", changes)
	}
	if conflict.Library != "Movies" {
		t.Errorf("losing copy should be named, got library %q", conflict.Library)
	}
	if !strings.Contains(conflict.Reason, "Movies 4K") {
		t.Errorf("conflict should name the winning library: %q", conflict.Reason)
	}
}

func TestPreviewStoreRoundTrip(t *testing.T) {
	io := &memState{m: map[string][]byte{}}
	var changes []Change
	for i := 0; i < previewChunkSize*2+7; i++ {
		changes = append(changes, Change{Direction: directionPlexToSilo, Media: fmt.Sprintf("Item %d", i),
			Library: "Movies", ArtworkType: "poster", Status: ChangeUnchanged})
	}
	res := newPreviewResult(changes, 0, previewMeta{StartedAt: nowRFC3339(), DryRun: true})
	if err := savePreview(context.Background(), io, res); err != nil {
		t.Fatal(err)
	}
	for key := range io.m {
		if !strings.HasPrefix(key, "preview/") {
			t.Errorf("preview wrote a key outside its namespace: %s", key)
		}
	}
	got, ok, err := loadPreview(context.Background(), io)
	if err != nil || !ok {
		t.Fatalf("loadPreview: ok=%v err=%v", ok, err)
	}
	if len(got.Changes) != len(changes) {
		t.Fatalf("loaded %d changes, want %d", len(got.Changes), len(changes))
	}
	if got.Meta.Total != len(changes) || got.Meta.Counts[string(ChangeUnchanged)] != len(changes) {
		t.Errorf("meta = %+v", got.Meta)
	}

	// A smaller plan clears the chunks it no longer needs.
	small := newPreviewResult(changes[:5], 0, previewMeta{StartedAt: nowRFC3339()})
	if err := savePreview(context.Background(), io, small); err != nil {
		t.Fatal(err)
	}
	got, ok, err = loadPreview(context.Background(), io)
	if err != nil || !ok || len(got.Changes) != 5 {
		t.Fatalf("after shrink: ok=%v len=%d err=%v", ok, len(got.Changes), err)
	}
}

func TestPreviewFilterAndPagination(t *testing.T) {
	var changes []Change
	for i := 0; i < previewPageSize+5; i++ {
		changes = append(changes, Change{Direction: directionPlexToSilo, Library: "Movies",
			ArtworkType: "poster", Status: ChangeUnchanged})
	}
	changes = append(changes, Change{Direction: directionPlexToSilo, Library: "TV",
		ArtworkType: "backdrop", Status: ChangeConflict})

	res := newPreviewResult(changes, 0, previewMeta{})
	first := buildPreviewPage(res, previewFilter{}, 1)
	if first.Total != len(changes) || len(first.Changes) != previewPageSize || !first.HasNext || first.Page != 1 {
		t.Fatalf("page 1 = %+v", first)
	}
	second := buildPreviewPage(res, previewFilter{}, 2)
	if second.Total != len(changes) || len(second.Changes) != 6 || second.HasNext || !second.HasPrev {
		t.Fatalf("page 2 = %+v", second)
	}
	conflicts := buildPreviewPage(res, previewFilter{Conflicts: true}, 1)
	if conflicts.Total != 1 || len(conflicts.Changes) != 1 || conflicts.Conflicts != 1 {
		t.Fatalf("conflict filter = %+v", conflicts)
	}
	tv := buildPreviewPage(res, previewFilter{Library: "TV"}, 1)
	if tv.Total != 1 || tv.Changes[0].ArtworkType != "backdrop" {
		t.Fatalf("library filter = %+v", tv)
	}
	if second.NextQuery != "" || second.PrevQuery != "" {
		t.Errorf("pagination queries = %q / %q", second.PrevQuery, second.NextQuery)
	}
	if !strings.Contains(first.NextQuery, "p_page=2") {
		t.Errorf("page 1 should link to page 2, got %q", first.NextQuery)
	}
}

func TestPickPostersDryRunKeepsState(t *testing.T) {
	st, err := loadState(context.Background(), &memState{m: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	sec := plexSection{Key: "1", Title: "Movies", UUID: "u-mov"}
	st.setPosterThumb("u-mov/10", "/old|mv-1")
	st.setPosterThumb("u-4k/10", "/old4k|mv-1")
	st.dirtyP = [posterShards]bool{} // ignore the setup writes

	s := &syncer{cfg: Config{DryRun: true}, state: st, summary: &runSummary{},
		rec: &changeRecorder{}, log: func(string, ...any) {}}
	winner := posterCandidate{
		job: posterJob{item: plexItem{RatingKey: "10", Title: "Film", Thumb: "/library/metadata/10/thumb/1"},
			contentID: "mv-1", library: "Movies", stateKey: "u-mov/10", stateVal: "new"},
		sec: sec,
	}
	unlabeled := posterJob{item: plexItem{RatingKey: "10", Title: "Film"}, contentID: "mv-1", stateKey: "u-4k/10"}
	s.pickPosters([]posterCandidate{winner}, []posterJob{unlabeled}, false)

	if got := st.posterThumb("u-4k/10"); got == "" {
		t.Fatal("dry run deleted poster state for an unlabeled duplicate")
	}
}

func pickPostersEnv(t *testing.T) *syncer {
	t.Helper()
	st, err := loadState(context.Background(), &memState{m: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	return &syncer{cfg: Config{}, state: st, summary: &runSummary{},
		rec: &changeRecorder{}, log: func(string, ...any) {}}
}

func duplicateCandidate(sec plexSection, ratingKey string, rank int) posterCandidate {
	return posterCandidate{
		job: posterJob{
			item:      plexItem{RatingKey: ratingKey, Title: "Gladiator", Year: 2000, Thumb: "/library/metadata/" + ratingKey + "/thumb/1"},
			contentID: "mv-gladiator", mediaType: "movie", library: sec.Title,
			stateKey: posterKey(sec, ratingKey),
		},
		sec: sec, rank: rank, changed: true,
	}
}

func TestSameLibraryDuplicateIsSkippedNotAConflict(t *testing.T) {
	s := pickPostersEnv(t)
	sec := plexSection{Key: "1", Title: "Films", Type: "movie", UUID: "u-films"}
	jobs := s.pickPosters([]posterCandidate{
		duplicateCandidate(sec, "10", 4),
		duplicateCandidate(sec, "11", 3),
	}, nil, false)
	if len(jobs) != 1 || jobs[0].item.RatingKey != "10" {
		t.Fatalf("jobs = %+v", jobs)
	}
	changes, _ := s.rec.snapshot()
	if findChange(changes, ChangeConflict) != nil {
		t.Fatalf("same-library duplicate reported as a conflict: %+v", changes)
	}
	skipped := findChange(changes, ChangeSkipped)
	if skipped == nil || skipped.Library != "Films" || !strings.Contains(skipped.Reason, "same library") {
		t.Fatalf("skipped = %+v", skipped)
	}
}

func TestSameNamedLibrariesDisambiguateTheConflict(t *testing.T) {
	s := pickPostersEnv(t)
	a := plexSection{Key: "1", Title: "Films", Type: "movie", UUID: "u-films-a"}
	b := plexSection{Key: "2", Title: "Films", Type: "movie", UUID: "u-films-b"}
	jobs := s.pickPosters([]posterCandidate{
		duplicateCandidate(a, "10", 4),
		duplicateCandidate(b, "20", 3),
	}, nil, false)
	if len(jobs) != 1 || jobs[0].item.RatingKey != "10" {
		t.Fatalf("jobs = %+v", jobs)
	}
	changes, _ := s.rec.snapshot()
	conflict := findChange(changes, ChangeConflict)
	if conflict == nil {
		t.Fatalf("cross-library duplicate is not a conflict: %+v", changes)
	}
	if !strings.Contains(conflict.Reason, "Films (section 1)") ||
		!strings.Contains(conflict.Library, "section 2") {
		t.Fatalf("conflict does not distinguish the libraries: %+v", conflict)
	}
}

func TestRepeatedPlexListingIsDeduped(t *testing.T) {
	sec := plexSection{Key: "1", Title: "Films", Type: "movie", UUID: "u-films"}
	c := duplicateCandidate(sec, "10", 4)
	got := dedupeCandidates([]posterCandidate{c, c})
	if len(got) != 1 {
		t.Fatalf("dedupeCandidates kept %d copies", len(got))
	}
}

func TestStatusPageShowsPreview(t *testing.T) {
	res := newPreviewResult([]Change{
		{Media: "Film (2020)", Library: "Movies", ArtworkType: "poster", Direction: directionPlexToSilo,
			Action: "replace", Reason: "poster changed in Plex", Status: ChangeWouldReplace},
		{Media: "Show", Library: "TV", ArtworkType: "logo", Direction: directionPlexToSilo,
			Status: ChangeSkipped, Reason: "Plex marks no single logo as selected"},
	}, 0, previewMeta{StartedAt: nowRFC3339(), Trigger: "preview", DryRun: true})
	page := buildPreviewPage(res, previewFilter{}, 1)
	var b strings.Builder
	err := statusPage.Execute(&b, map[string]any{
		"FormToken": "t", "Preview": page, "GlobalDryRun": true,
		"PlexWrites": true, "PlexLocked": true, "PlexPreviewReady": true,
		"DirectionLabel": "Plex → Silo",
	})
	if err != nil {
		t.Fatal(err)
	}
	html := b.String()
	for _, want := range []string{
		"Dry run — No changes applied",
		"Preview changes",
		"Run sync (dry run)",
		"Would replace",
		"Film (2020)",
		"Plex marks no single logo as selected",
		`name="p_status"`,
		`action="preview"`,
		`action="run"`,
		"Confirm Plex writes",
		"Plex writes are locked",
		"Plex → Silo",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("status page missing %q", want)
		}
	}
}

func TestManifestPreviewRoutes(t *testing.T) {
	var m struct {
		Routes []struct {
			Method string `json:"method"`
			Path   string `json:"path"`
			Access string `json:"access"`
		} `json:"http_routes"`
	}
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, r := range m.Routes {
		found[r.Method+" "+r.Path] = r.Access == "admin"
	}
	for _, route := range []string{"POST /preview", "POST /run"} {
		if !found[route] {
			t.Errorf("manifest is missing admin route %s", route)
		}
	}
}

func TestConfigDirections(t *testing.T) {
	parse := func(values map[string]any) Config {
		v, err := toStruct(values)
		if err != nil {
			t.Fatal(err)
		}
		return parseConfig([]*pluginv1.ConfigEntry{{Key: "settings", Value: v}})
	}
	if c := parseConfig(nil); c.NoPlexToSilo || c.SyncToPlex || c.Direction() != directionPlexToSilo {
		t.Fatalf("default direction = %+v", c)
	}
	if c := parse(map[string]any{"sync_from_plex": false, "sync_to_plex": true}); c.Direction() != directionSiloToPlex {
		t.Fatalf("Silo → Plex direction = %q", c.Direction())
	}
	if c := parse(map[string]any{"sync_from_plex": true, "sync_to_plex": true}); c.Direction() != directionBoth {
		t.Fatalf("bidirectional direction = %q", c.Direction())
	}
	if c := parse(map[string]any{"sync_from_plex": false, "sync_to_plex": false}); c.Direction() != "" {
		t.Fatalf("no-direction = %q", c.Direction())
	}
	// The unreleased write_to_plex/bidirectional pair still maps correctly.
	if c := parse(map[string]any{"write_to_plex": true}); c.Direction() != directionSiloToPlex {
		t.Fatalf("legacy Silo → Plex = %q", c.Direction())
	}
	if c := parse(map[string]any{"write_to_plex": true, "bidirectional": true}); c.Direction() != directionBoth {
		t.Fatalf("legacy bidirectional = %q", c.Direction())
	}
	if c := parse(map[string]any{"write_to_plex": false, "bidirectional": true}); c.Direction() != directionPlexToSilo {
		t.Fatalf("legacy off = %q", c.Direction())
	}
}

func keysOf(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
