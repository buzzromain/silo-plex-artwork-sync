package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtimehost"
)

type outMedia struct {
	items   map[string]runtimehost.CatalogMediaItem
	urls    map[string]string
	imgBase string
}

func (f *outMedia) ListLibraryMedia(_ context.Context, req runtimehost.ListLibraryMediaRequest) (*runtimehost.ListLibraryMediaResponse, error) {
	var out []runtimehost.CatalogMediaItem
	for _, it := range f.items {
		if len(req.LibraryIDs) == 0 || containsString(req.LibraryIDs, it.LibraryID) {
			out = append(out, it)
		}
	}
	return &runtimehost.ListLibraryMediaResponse{Items: out, TotalCount: len(out)}, nil
}

func (f *outMedia) ResolveCatalogImageURLs(_ context.Context, paths []string, _ string) (map[string]string, error) {
	out := map[string]string{}
	for _, p := range paths {
		if u, ok := f.urls[p]; ok {
			out[p] = u
		}
	}
	return out, nil
}

func containsString(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

type outUpload struct {
	ratingKey string
	route     string
	body      []byte
}

type outPlex struct {
	mu            sync.Mutex
	thumbs        map[string]string
	selected      map[string]string
	uploads       []outUpload
	restores      []outRestore
	failSelection bool
}

type outRestore struct {
	ratingKey string
	element   string
	previous  string
}

func (f *outPlex) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		path := r.URL.Path
		if r.Method == http.MethodGet && (strings.HasSuffix(path, "/posters") ||
			strings.HasSuffix(path, "/arts") || strings.HasSuffix(path, "/clearLogos")) {
			if f.failSelection {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			parts := strings.Split(strings.Trim(path, "/"), "/")
			key := parts[2]
			selected := f.selected[key]
			_, _ = io.WriteString(w, `{"MediaContainer":{"Metadata":[{"ratingKey":"`+selected+`","selected":true},{"ratingKey":"metadata://other"}]}}`)
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/library/metadata/") {
			key := strings.TrimPrefix(path, "/library/metadata/")
			_, _ = io.WriteString(w, `{"MediaContainer":{"Metadata":[{"ratingKey":"`+key+`","thumb":"`+f.thumbs[key]+`"}]}}`)
			return
		}
		if (r.Method == http.MethodPut || r.Method == http.MethodDelete) && strings.HasPrefix(path, "/library/metadata/") {
			parts := strings.Split(strings.Trim(path, "/"), "/")
			if len(parts) != 4 {
				t.Errorf("unexpected Plex restore path %s", path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			f.restores = append(f.restores, outRestore{ratingKey: parts[2], element: parts[3],
				previous: r.URL.Query().Get("url")})
			_, _ = io.WriteString(w, `{}`)
			return
		}
		if r.Method == http.MethodPost && strings.Contains(path, "/library/metadata/") {
			parts := strings.Split(strings.Trim(path, "/"), "/")
			if len(parts) != 4 {
				t.Errorf("unexpected Plex upload path %s", path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			body, _ := io.ReadAll(r.Body)
			f.uploads = append(f.uploads, outUpload{ratingKey: parts[2], route: parts[3], body: body})
			f.thumbs[parts[2]] = "/library/metadata/" + parts[2] + "/thumb/999"
			_, _ = io.WriteString(w, `{}`)
			return
		}
		t.Errorf("unexpected Plex request %s %s", r.Method, path)
		w.WriteHeader(http.StatusNotFound)
	})
}

func outboundEnv(t *testing.T, cfg Config) (*syncer, *outMedia, *outPlex) {
	t.Helper()
	plex := &outPlex{thumbs: map[string]string{"10": "/library/metadata/10/thumb/old"},
		selected: map[string]string{"10": "metadata://posters/old"}}
	plexSrv := httptest.NewServer(plex.handler(t))
	t.Cleanup(plexSrv.Close)
	imgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(pngNamed(r.URL.Path))
	}))
	t.Cleanup(imgSrv.Close)

	media := &outMedia{
		items: map[string]runtimehost.CatalogMediaItem{
			"mv-1": {MediaID: "mv-1", LibraryID: "1", MediaType: "movie", Title: "Film",
				PosterURL: "silo://poster/mv-1"},
		},
		urls:    map[string]string{"silo://poster/mv-1": imgSrv.URL + "/poster-1.png"},
		imgBase: imgSrv.URL,
	}
	st, err := loadState(context.Background(), &memState{m: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	links, err := loadLinks(context.Background(), &memState{m: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	undo, err := loadUndo(context.Background(), &memState{m: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	s := &syncer{
		cfg:             cfg,
		plex:            newPlexClient(plexSrv.URL, "plex-token"),
		plexW:           newPlexWriter(plexSrv.URL, "plex-token"),
		silo:            newSiloClient("http://127.0.0.1:1", "sa_admin"),
		media:           media,
		state:           st,
		links:           links,
		undo:            undo,
		allowPlexWrites: true,
		summary:         &runSummary{},
		rec:             &changeRecorder{},
		log:             func(string, ...any) {},
	}
	s.progress = nil
	return s, media, plex
}

func movieCandidate() (plexSection, posterCandidate) {
	sec := plexSection{Key: "1", Title: "Movies", Type: "movie", UUID: "u-mov"}
	it := plexItem{RatingKey: "10", Title: "Film", Type: "movie", Thumb: "/library/metadata/10/thumb/old"}
	return sec, posterCandidate{
		job: posterJob{item: it, contentID: "mv-1", mediaType: "movie", tmdb: "100",
			library: "Movies", siloLib: "1", stateKey: "u-mov/10", stateVal: it.Thumb + "|mv-1"},
		sec: sec,
	}
}

func findChange(changes []Change, status ChangeStatus) *Change {
	for i, c := range changes {
		if c.Status == status {
			return &changes[i]
		}
	}
	return nil
}

func TestOutboundWritesPosterToPlex(t *testing.T) {
	s, _, plex := outboundEnv(t, Config{NoPlexToSilo: true, SyncToPlex: true})
	_, cand := movieCandidate()
	if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 1 {
		t.Fatalf("uploads = %+v", plex.uploads)
	}
	got := plex.uploads[0]
	if got.ratingKey != "10" || got.route != "posters" || !strings.Contains(string(got.body), "/poster-1.png") {
		t.Fatalf("upload = %+v", got)
	}
	changes, _ := s.rec.snapshot()
	up := findChange(changes, ChangeWouldUpload)
	if up == nil || up.Direction != directionSiloToPlex || up.Source != "Silo" || up.Target != "Plex" {
		t.Fatalf("plan = %+v", changes)
	}
	if s.links.get("mv-1/poster") == nil {
		t.Fatal("link was not recorded")
	}
}

func TestOutboundSkipsUnchangedAndWritesReplacements(t *testing.T) {
	s, media, plex := outboundEnv(t, Config{NoPlexToSilo: true, SyncToPlex: true})
	_, cand := movieCandidate()
	ctx := context.Background()
	if err := s.syncOutbound(ctx, []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 1 {
		t.Fatalf("first run uploads %d", len(plex.uploads))
	}
	// Same Silo artwork: nothing is written again.
	if err := s.syncOutbound(ctx, []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 1 {
		t.Fatalf("unchanged run uploaded again: %+v", plex.uploads)
	}
	// Silo artwork changes: only then is Plex written again.
	media.items["mv-1"] = runtimehost.CatalogMediaItem{MediaID: "mv-1", LibraryID: "1",
		MediaType: "movie", Title: "Film", PosterURL: "silo://poster/mv-1-v2"}
	media.urls["silo://poster/mv-1-v2"] = media.imgBase + "/poster-2.png"
	if err := s.syncOutbound(ctx, []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 2 {
		t.Fatalf("changed Silo artwork should upload once: %+v", plex.uploads)
	}
}

func TestOutboundDryRunAndApprovalGate(t *testing.T) {
	s, _, plex := outboundEnv(t, Config{NoPlexToSilo: true, SyncToPlex: true})
	_, cand := movieCandidate()
	s.cfg.DryRun = true
	if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 0 {
		t.Fatalf("dry run wrote to Plex: %+v", plex.uploads)
	}
	changes, _ := s.rec.snapshot()
	if findChange(changes, ChangeWouldUpload) == nil {
		t.Fatalf("dry run did not plan the upload: %+v", changes)
	}

	s.cfg.DryRun = false
	s.allowPlexWrites = false
	s.rec = &changeRecorder{}
	if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 0 {
		t.Fatalf("unapproved run wrote to Plex: %+v", plex.uploads)
	}
	changes, _ = s.rec.snapshot()
	if findChange(changes, ChangeSkipped) == nil {
		t.Fatalf("unapproved run should be skipped: %+v", changes)
	}
}

func TestOutboundBidirectionalConflictPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy string
		writes int
		status ChangeStatus
	}{
		{"prefer plex", conflictPreferPlex, 0, ChangeConflict},
		{"prefer silo", conflictPreferSilo, 1, ChangeWouldReplace},
		{"skip", conflictSkip, 0, ChangeConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, media, plex := outboundEnv(t, Config{SyncToPlex: true, ConflictPolicy: tc.policy})
			_, cand := movieCandidate()
			// Both sides changed since the last sync.
			ref := siloArtRefFromURL(media.urls["silo://poster/mv-1"]).Ref
			s.links.set("mv-1/poster", linkState{Plex: "/library/metadata/10/thumb/last", Silo: ref})
			media.items["mv-1"] = runtimehost.CatalogMediaItem{MediaID: "mv-1", LibraryID: "1",
				MediaType: "movie", Title: "Film", PosterURL: "silo://poster/mv-1-new"}
			media.urls["silo://poster/mv-1-new"] = media.imgBase + "/poster-new.png"
			cand.job.item.Thumb = "/library/metadata/10/thumb/new"
			if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
				t.Fatal(err)
			}
			if len(plex.uploads) != tc.writes {
				t.Fatalf("uploads = %+v, want %d", plex.uploads, tc.writes)
			}
			changes, _ := s.rec.snapshot()
			if findChange(changes, tc.status) == nil {
				t.Fatalf("missing %s: %+v", tc.status, changes)
			}
		})
	}
}

func TestPlexWriteSignatureTracksScope(t *testing.T) {
	cfg := Config{SyncToPlex: true, SyncBackdrops: true, ConflictPolicy: conflictPreferPlex}
	a := plexWriteSignature(cfg, []string{"a", "b"})
	if a != plexWriteSignature(cfg, []string{"b", "a"}) {
		t.Fatal("signature depends on library order")
	}
	if a == plexWriteSignature(cfg, []string{"a"}) {
		t.Fatal("signature did not change with libraries")
	}
	cfg.SyncLogos = true
	if a == plexWriteSignature(cfg, []string{"a", "b"}) {
		t.Fatal("signature did not change with artwork types")
	}
	if a == plexWriteSignature(Config{SyncToPlex: true, SyncBackdrops: true,
		ConflictPolicy: conflictPreferPlex, PlexURL: "http://other:32400"}, []string{"a", "b"}) {
		t.Fatal("signature did not change with the Plex server")
	}
}

func TestUndoCapturesPreviousPlexArtwork(t *testing.T) {
	s, _, _ := outboundEnv(t, Config{NoPlexToSilo: true, SyncToPlex: true})
	_, cand := movieCandidate()
	if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	records := s.undo.all()
	if len(records) != 1 {
		t.Fatalf("undo records = %+v", records)
	}
	if records[0].Previous != "metadata://posters/old" || records[0].Type != ArtPoster {
		t.Fatalf("undo record = %+v", records[0])
	}
	// A second write keeps the original pre-plugin selection.
	s.links = nil
	if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if got := s.undo.all(); len(got) != 1 || got[0].Previous != "metadata://posters/old" {
		t.Fatalf("undo record was overwritten: %+v", got)
	}
}

func TestUndoRefusesWriteWhenPreviousArtworkCannotBeRead(t *testing.T) {
	s, _, plex := outboundEnv(t, Config{NoPlexToSilo: true, SyncToPlex: true})
	plex.failSelection = true
	_, cand := movieCandidate()
	if err := s.syncOutbound(context.Background(), []posterCandidate{cand}); err != nil {
		t.Fatal(err)
	}
	if len(plex.uploads) != 0 {
		t.Fatalf("write happened without an undo record: %+v", plex.uploads)
	}
	if len(s.undo.all()) != 0 {
		t.Fatalf("undo = %+v", s.undo.all())
	}
	changes, _ := s.rec.snapshot()
	if findChange(changes, ChangeError) == nil {
		t.Fatalf("expected an error change: %+v", changes)
	}
}

func TestPlexRestoreSelectsPreviousArtwork(t *testing.T) {
	s, _, plex := outboundEnv(t, Config{NoPlexToSilo: true, SyncToPlex: true})
	ctx := context.Background()
	if err := s.plexW.RestoreArtwork(ctx, "10", ArtPoster, "metadata://posters/old"); err != nil {
		t.Fatal(err)
	}
	if len(plex.restores) != 1 || plex.restores[0].element != "poster" ||
		plex.restores[0].previous != "metadata://posters/old" {
		t.Fatalf("restores = %+v", plex.restores)
	}
	if err := s.plexW.RestoreArtwork(ctx, "10", ArtBackdrop, ""); err != nil {
		t.Fatal(err)
	}
	if len(plex.restores) != 2 || plex.restores[1].element != "art" || plex.restores[1].previous != "" {
		t.Fatalf("restores = %+v", plex.restores)
	}
}

func TestManifestHasPlexWriteSettings(t *testing.T) {
	var m struct {
		Schema []struct {
			Schema string `json:"json_schema"`
		} `json:"global_config_schema"`
	}
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Schema) == 0 || !strings.Contains(m.Schema[0].Schema, "sync_from_plex") ||
		!strings.Contains(m.Schema[0].Schema, "sync_to_plex") || !strings.Contains(m.Schema[0].Schema, "conflict_policy") {
		t.Fatalf("manifest schema = %+v", m.Schema)
	}
}

func TestConflictPolicyIsASelect(t *testing.T) {
	type option struct {
		Value string `json:"value"`
		Label string `json:"label"`
	}
	type condition struct {
		Field  string   `json:"field"`
		Equals []string `json:"equals"`
	}
	type field struct {
		Key      string      `json:"key"`
		Control  string      `json:"control"`
		Options  []option    `json:"options"`
		ShowWhen []condition `json:"show_when"`
	}
	var m struct {
		Schema []struct {
			AdminForm struct {
				Fields []field `json:"fields"`
			} `json:"admin_form"`
		} `json:"global_config_schema"`
	}
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Schema) == 0 {
		t.Fatal("manifest has no config schema")
	}
	var found *field
	for i := range m.Schema[0].AdminForm.Fields {
		if m.Schema[0].AdminForm.Fields[i].Key == "conflict_policy" {
			found = &m.Schema[0].AdminForm.Fields[i]
			break
		}
	}
	if found == nil {
		t.Fatal("conflict_policy field is missing")
	}
	if found.Control != "ADMIN_FORM_CONTROL_SELECT" {
		t.Fatalf("control = %q", found.Control)
	}
	if len(found.Options) != 3 {
		t.Fatalf("options = %+v", found.Options)
	}
	if len(found.ShowWhen) != 2 || found.ShowWhen[0].Field != "sync_from_plex" ||
		found.ShowWhen[1].Field != "sync_to_plex" {
		t.Fatalf("show_when = %+v", found.ShowWhen)
	}
}
