package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// The preview is the plan a sync would carry out. A preview and a real run use
// the same discovery, matching and decision code; the only difference is
// whether the resulting writes are applied. These constants name the
// directions a plan can cover. Only Plex -> Silo exists in this plugin today,
// but the model keeps the direction on every change so a future direction can
// be added without a second planning implementation.
const (
	directionPlexToSilo = "plex_to_silo"
	directionSiloToPlex = "silo_to_plex"
	directionBoth       = "bidirectional"
)

func directionLabel(d string) string {
	switch d {
	case directionPlexToSilo:
		return "Plex → Silo"
	case directionSiloToPlex:
		return "Silo → Plex"
	case directionBoth:
		return "Bidirectional"
	}
	return d
}

// ChangeStatus is the outcome of planning one artwork or collection change.
type ChangeStatus string

const (
	ChangeWouldUpload   ChangeStatus = "would_upload"
	ChangeWouldReplace  ChangeStatus = "would_replace"
	ChangeUnchanged     ChangeStatus = "unchanged"
	ChangeConflict      ChangeStatus = "conflict"
	ChangeMissingSource ChangeStatus = "missing_source"
	ChangeNoMatch       ChangeStatus = "no_match"
	ChangeUnsupported   ChangeStatus = "unsupported"
	ChangeSkipped       ChangeStatus = "skipped"
	ChangeError         ChangeStatus = "error"
)

func (s ChangeStatus) Label() string {
	switch s {
	case ChangeWouldUpload:
		return "Would upload"
	case ChangeWouldReplace:
		return "Would replace"
	case ChangeUnchanged:
		return "Unchanged"
	case ChangeConflict:
		return "Conflict detected"
	case ChangeMissingSource:
		return "Missing source artwork"
	case ChangeNoMatch:
		return "No matching item"
	case ChangeUnsupported:
		return "Unsupported artwork type"
	case ChangeSkipped:
		return "Skipped"
	case ChangeError:
		return "Error"
	}
	return string(s)
}

// class is the CSS suffix the status page uses for the badge.
func (s ChangeStatus) class() string {
	switch s {
	case ChangeWouldUpload, ChangeWouldReplace:
		return "warn"
	case ChangeUnchanged:
		return "ok"
	case ChangeConflict, ChangeMissingSource, ChangeNoMatch, ChangeUnsupported, ChangeError:
		return "bad"
	}
	return "muted"
}

// pending reports whether a real run would write something for this change.
func (s ChangeStatus) pending() bool {
	return s == ChangeWouldUpload || s == ChangeWouldReplace
}

// Change is one planned decision, detailed enough to explain it on the status
// page without re-reading Plex or Silo.
type Change struct {
	Direction   string       `json:"direction"`
	Media       string       `json:"media,omitempty"`
	Library     string       `json:"library,omitempty"`
	ArtworkType string       `json:"artwork_type"`
	Source      string       `json:"source,omitempty"`
	Target      string       `json:"target,omitempty"`
	Action      string       `json:"action,omitempty"`
	Reason      string       `json:"reason,omitempty"`
	Conflict    string       `json:"conflict,omitempty"`
	Limitation  string       `json:"limitation,omitempty"`
	Status      ChangeStatus `json:"status"`
	Season      int          `json:"season,omitempty"`
	SiloItem    string       `json:"silo_item,omitempty"`
	Before      string       `json:"before,omitempty"`
	After       string       `json:"after,omitempty"`
}

// changeRecorder collects a plan while the syncer makes its decisions. It is
// nil-safe: tests and callers that do not want a plan leave it unset.
type changeRecorder struct {
	mu      sync.Mutex
	changes []Change
	dropped int
}

func (r *changeRecorder) add(c Change) {
	if r == nil {
		return
	}
	if c.Direction == "" {
		c.Direction = directionPlexToSilo
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.changes) >= previewMaxChanges {
		r.dropped++
		return
	}
	r.changes = append(r.changes, c)
}

func (r *changeRecorder) snapshot() ([]Change, int) {
	if r == nil {
		return nil, 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Change, len(r.changes))
	copy(out, r.changes)
	return out, r.dropped
}

// Persisted preview. Kept in its own keys, never mixed with the sync state
// used for change detection.
const (
	previewMetaKey    = "preview/meta"
	previewChunkKey   = "preview/chunk/%03d"
	previewChunkSize  = 500
	previewChunkBytes = 200 << 10
	previewMaxChanges = 10000
	previewPageSize   = 50
)

type previewMeta struct {
	StartedAt  string         `json:"started_at"`
	FinishedAt string         `json:"finished_at,omitempty"`
	Trigger    string         `json:"trigger,omitempty"`
	Mode       string         `json:"mode,omitempty"`
	DryRun     bool           `json:"dry_run,omitempty"`
	Signature  string         `json:"signature,omitempty"`
	Total      int            `json:"total"`
	Truncated  bool           `json:"truncated,omitempty"`
	Counts     map[string]int `json:"counts,omitempty"`
	Libraries  []string       `json:"libraries,omitempty"`
	Types      []string       `json:"types,omitempty"`
	Directions []string       `json:"directions,omitempty"`
	Statuses   []string       `json:"statuses,omitempty"`
	Chunks     int            `json:"chunks"`
	Summary    *runSummary    `json:"summary,omitempty"`
}

type previewResult struct {
	Meta    previewMeta
	Changes []Change
}

// newPreviewResult turns a recorded plan into the result saved for the status
// page.
func newPreviewResult(changes []Change, dropped int, meta previewMeta) *previewResult {
	res := &previewResult{Meta: meta, Changes: changes}
	res.Meta.Total = len(changes)
	res.Meta.Truncated = dropped > 0
	res.Meta.Counts = map[string]int{}
	libs := map[string]bool{}
	types := map[string]bool{}
	dirs := map[string]bool{}
	statuses := map[string]bool{}
	for _, c := range changes {
		res.Meta.Counts[string(c.Status)]++
		if c.Library != "" {
			libs[c.Library] = true
		}
		if c.ArtworkType != "" {
			types[c.ArtworkType] = true
		}
		if c.Direction != "" {
			dirs[c.Direction] = true
		}
		statuses[string(c.Status)] = true
	}
	for s := range statuses {
		res.Meta.Statuses = append(res.Meta.Statuses, s)
	}
	sort.Slice(res.Meta.Statuses, func(i, j int) bool {
		return ChangeStatus(res.Meta.Statuses[i]).Label() < ChangeStatus(res.Meta.Statuses[j]).Label()
	})
	res.Meta.Libraries = sortedKeys(libs)
	res.Meta.Types = sortedKeys(types)
	res.Meta.Directions = sortedKeys(dirs)
	return res
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// savePreview writes the plan in chunked keys. The meta key is written last so
// a half-written plan is never mistaken for a complete one.
func savePreview(ctx context.Context, io stateIO, res *previewResult) error {
	if io == nil || res == nil {
		return nil
	}
	var chunks [][]Change
	var current []Change
	currentBytes := 0
	for _, c := range res.Changes {
		encoded, err := json.Marshal(c)
		if err != nil {
			return err
		}
		if len(current) > 0 && (len(current) >= previewChunkSize || currentBytes+len(encoded) > previewChunkBytes) {
			chunks = append(chunks, current)
			current, currentBytes = nil, 0
		}
		current = append(current, c)
		currentBytes += len(encoded) + 2
	}
	if len(current) > 0 {
		chunks = append(chunks, current)
	}
	if data, found, err := io.ReadInstanceState(ctx, previewMetaKey); err == nil && found && len(data) > 0 {
		var old previewMeta
		if json.Unmarshal(data, &old) == nil && old.Chunks > len(chunks) {
			for i := len(chunks); i < old.Chunks; i++ {
				if err := io.WriteInstanceState(ctx, fmt.Sprintf(previewChunkKey, i), []byte("[]")); err != nil {
					return err
				}
			}
		}
	}
	for i, chunk := range chunks {
		data, err := json.Marshal(chunk)
		if err != nil {
			return err
		}
		if err := io.WriteInstanceState(ctx, fmt.Sprintf(previewChunkKey, i), data); err != nil {
			return err
		}
	}
	res.Meta.Chunks = len(chunks)
	data, err := json.Marshal(res.Meta)
	if err != nil {
		return err
	}
	return io.WriteInstanceState(ctx, previewMetaKey, data)
}

// loadPreview reads the saved plan. ok is false when no preview has run.
func loadPreview(ctx context.Context, io stateIO) (*previewResult, bool, error) {
	if io == nil {
		return nil, false, nil
	}
	data, found, err := io.ReadInstanceState(ctx, previewMetaKey)
	if err != nil || !found || len(data) == 0 {
		return nil, false, err
	}
	var meta previewMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, false, err
	}
	res := &previewResult{Meta: meta}
	for i := 0; i < meta.Chunks; i++ {
		data, found, err := io.ReadInstanceState(ctx, fmt.Sprintf(previewChunkKey, i))
		if err != nil {
			return nil, false, err
		}
		if !found || len(data) == 0 {
			continue
		}
		var chunk []Change
		if err := json.Unmarshal(data, &chunk); err != nil {
			return nil, false, err
		}
		res.Changes = append(res.Changes, chunk...)
	}
	return res, true, nil
}

// cachedPreview returns the last plan, reading it from instance state once per
// process. A run refreshes the cache as soon as it has saved its plan.
func (p *plugin) cachedPreview(ctx context.Context, io stateIO) (*previewResult, bool, error) {
	p.previewMu.Lock()
	defer p.previewMu.Unlock()
	if p.previewCached {
		return p.previewBox, p.previewBox != nil, nil
	}
	res, ok, err := loadPreview(ctx, io)
	if err != nil {
		return nil, false, err
	}
	p.previewBox, p.previewCached = res, true
	return res, ok, nil
}

func (p *plugin) setPreviewCache(res *previewResult) {
	p.previewMu.Lock()
	p.previewBox, p.previewCached = res, true
	p.previewMu.Unlock()
}

// previewFilter is the status page's results filter.
type previewFilter struct {
	Direction string
	Library   string
	Type      string
	Status    string
	Conflicts bool
}

func previewFilterFromQuery(q url.Values) previewFilter {
	f := previewFilter{
		Direction: str(q.Get("p_dir")),
		Library:   str(q.Get("p_library")),
		Type:      str(q.Get("p_type")),
		Status:    str(q.Get("p_status")),
	}
	if v := q.Get("p_conflicts"); v == "1" || v == "true" {
		f.Conflicts = true
	}
	return f
}

func (f previewFilter) matches(c Change) bool {
	if f.Direction != "" && c.Direction != f.Direction {
		return false
	}
	if f.Library != "" && c.Library != f.Library {
		return false
	}
	if f.Type != "" && c.ArtworkType != f.Type {
		return false
	}
	if f.Status != "" && string(c.Status) != f.Status {
		return false
	}
	if f.Conflicts && c.Status != ChangeConflict {
		return false
	}
	return true
}

func (f previewFilter) query(page int) string {
	v := url.Values{}
	if f.Direction != "" {
		v.Set("p_dir", f.Direction)
	}
	if f.Library != "" {
		v.Set("p_library", f.Library)
	}
	if f.Type != "" {
		v.Set("p_type", f.Type)
	}
	if f.Status != "" {
		v.Set("p_status", f.Status)
	}
	if f.Conflicts {
		v.Set("p_conflicts", "1")
	}
	if page > 1 {
		v.Set("p_page", strconv.Itoa(page))
	}
	if len(v) == 0 {
		return ""
	}
	return "?" + v.Encode()
}

type previewOption struct {
	Value string
	Label string
}

type previewPage struct {
	Meta        previewMeta
	Changes     []Change
	Filter      previewFilter
	Page        int
	Pages       int
	Total       int
	WouldWrite  int
	PlexPending int
	Conflicts   int
	Errors      int
	Unchanged   int
	Libraries   []previewOption
	Types       []previewOption
	Directions  []previewOption
	Statuses    []previewOption
	HasPrev     bool
	HasNext     bool
	PrevQuery   string
	NextQuery   string
	ClearQuery  string
	Truncated   bool
}

// buildPreviewPage filters the saved plan and slices the requested page.
func buildPreviewPage(res *previewResult, f previewFilter, page int) *previewPage {
	if res == nil {
		return nil
	}
	var filtered []Change
	for _, c := range res.Changes {
		if f.matches(c) {
			filtered = append(filtered, c)
		}
	}
	pages := (len(filtered) + previewPageSize - 1) / previewPageSize
	if pages < 1 {
		pages = 1
	}
	if page < 1 {
		page = 1
	}
	if page > pages {
		page = pages
	}
	start := (page - 1) * previewPageSize
	end := min(start+previewPageSize, len(filtered))
	out := &previewPage{
		Meta:       res.Meta,
		Filter:     f,
		Page:       page,
		Pages:      pages,
		Total:      len(filtered),
		Truncated:  res.Meta.Truncated,
		ClearQuery: (previewFilter{}).query(1),
	}
	if start < len(filtered) {
		out.Changes = filtered[start:end]
	}
	for _, c := range filtered {
		switch c.Status {
		case ChangeWouldUpload, ChangeWouldReplace:
			out.WouldWrite++
			if c.Direction == directionSiloToPlex {
				out.PlexPending++
			}
		case ChangeConflict:
			out.Conflicts++
		case ChangeError:
			out.Errors++
		case ChangeUnchanged:
			out.Unchanged++
		}
	}
	out.Libraries = optionList(res.Meta.Libraries, nil)
	out.Types = optionList(res.Meta.Types, artworkTypeLabel)
	out.Directions = optionList(res.Meta.Directions, directionLabel)
	out.Statuses = optionList(res.Meta.Statuses, func(s string) string { return ChangeStatus(s).Label() })
	if page > 1 {
		out.HasPrev = true
		out.PrevQuery = f.query(page - 1)
	}
	if page < pages {
		out.HasNext = true
		out.NextQuery = f.query(page + 1)
	}
	return out
}

func optionList(values []string, label func(string) string) []previewOption {
	out := make([]previewOption, 0, len(values))
	for _, v := range values {
		l := v
		if label != nil {
			l = label(v)
		}
		out = append(out, previewOption{Value: v, Label: l})
	}
	return out
}

func artworkTypeLabel(t string) string {
	switch t {
	case "poster":
		return "Poster"
	case "backdrop":
		return "Backdrop"
	case "logo":
		return "Logo"
	case "season_poster":
		return "Season poster"
	case "collection":
		return "Collection"
	case "collection_backdrop":
		return "Collection backdrop"
	case "artwork":
		return "Item"
	}
	return t
}

// pageFromQuery parses the page number, defaulting to 1.
func pageFromQuery(q url.Values) int {
	n, err := strconv.Atoi(q.Get("p_page"))
	if err != nil || n < 1 {
		return 1
	}
	return n
}

// changeReason joins the reason, conflict and limitation into one readable
// line for the results table.
func changeDetail(c Change) string {
	var parts []string
	for _, p := range []string{c.Reason, c.Conflict, c.Limitation} {
		if p != "" {
			parts = append(parts, p)
		}
	}
	return strings.Join(parts, " · ")
}

// pathOnly strips the recorded Silo id from a stored fingerprint, leaving the
// Plex path for display.
func pathOnly(fingerprint string) string {
	if i := strings.IndexByte(fingerprint, '|'); i >= 0 {
		return fingerprint[:i]
	}
	return fingerprint
}

// policyLabel names the duplicate-title choice recorded in the run's policy
// signature.
func policyLabel(signature string) string {
	switch {
	case strings.HasPrefix(signature, winnerPriority):
		return "library priority"
	case signature == winnerLowestRes:
		return "lowest resolution"
	}
	return "highest resolution"
}
