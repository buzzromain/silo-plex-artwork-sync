package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// PlexWriter uploads artwork to Plex. Plex accepts the image bytes directly on
// its artwork collection routes, so the plugin does not need to host the image
// or ask Plex to fetch a URL.
type PlexWriter struct {
	baseURL string
	token   string
	http    *http.Client
}

func newPlexWriter(baseURL, token string) *PlexWriter {
	return &PlexWriter{baseURL: strings.TrimRight(baseURL, "/"), token: token,
		http: &http.Client{Timeout: 3 * time.Minute}}
}

// plexArtworkRoute is the artwork collection a type is uploaded to.
func plexArtworkRoute(t ArtworkType) string {
	switch t {
	case ArtBackdrop, ArtCollectionBackdrop:
		return "arts"
	case ArtLogo:
		return "clearLogos"
	}
	return "posters"
}

// UploadArtwork posts the image bytes to Plex for one item. ratingKey is the
// movie, show, season or collection; Plex replaces the image of that type and
// locks it, exactly as an upload from its own web UI does.
func (p *PlexWriter) UploadArtwork(ctx context.Context, ratingKey string, t ArtworkType, data []byte) error {
	if ratingKey == "" || strings.ContainsAny(ratingKey, "/?#") {
		return fmt.Errorf("invalid Plex rating key %q", ratingKey)
	}
	path := "/library/metadata/" + url.PathEscape(ratingKey) + "/" + plexArtworkRoute(t)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("X-Plex-Token", p.token)
	req.Header.Set("X-Plex-Client-Identifier", "silo-kometa-sync")
	req.Header.Set("X-Plex-Product", "Silo Plex Artwork Sync")
	req.Header.Set("Content-Type", sniffImageType(data))
	req.Header.Set("Accept", "application/json")
	resp, err := p.http.Do(req)
	if err != nil {
		return fmt.Errorf("plex upload %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("plex upload %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// SelectedArtworkKey returns the rating key of the artwork Plex currently
// selects for an item and type. It is recorded before an upload so the
// previous choice can be restored later.
func (p *PlexWriter) SelectedArtworkKey(ctx context.Context, ratingKey string, t ArtworkType) (string, error) {
	if ratingKey == "" || strings.ContainsAny(ratingKey, "/?#") {
		return "", fmt.Errorf("invalid Plex rating key %q", ratingKey)
	}
	path := "/library/metadata/" + url.PathEscape(ratingKey) + "/" + plexArtworkRoute(t)
	req, err := p.newRequest(ctx, http.MethodGet, path)
	if err != nil {
		return "", err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("plex %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("plex %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out struct {
		MediaContainer struct {
			Metadata []struct {
				RatingKey string `json:"ratingKey"`
				Selected  bool   `json:"selected"`
			} `json:"Metadata"`
		} `json:"MediaContainer"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("plex %s: %w", path, err)
	}
	for _, m := range out.MediaContainer.Metadata {
		if m.Selected {
			return m.RatingKey, nil
		}
	}
	return "", nil
}

// plexArtworkElement is the singular artwork element used to select or clear
// the current choice.
func plexArtworkElement(t ArtworkType) string {
	switch t {
	case ArtBackdrop, ArtCollectionBackdrop:
		return "art"
	case ArtLogo:
		return "clearLogo"
	}
	return "poster"
}

// RestoreArtwork selects the artwork Plex had before this plugin wrote to the
// item. An empty previous key deletes the uploaded artwork, so Plex falls back
// to its own choice.
func (p *PlexWriter) RestoreArtwork(ctx context.Context, ratingKey string, t ArtworkType, previous string) error {
	if ratingKey == "" || strings.ContainsAny(ratingKey, "/?#") {
		return fmt.Errorf("invalid Plex rating key %q", ratingKey)
	}
	element := plexArtworkElement(t)
	path := "/library/metadata/" + url.PathEscape(ratingKey) + "/" + element
	method := http.MethodPut
	if previous == "" {
		method = http.MethodDelete
	}
	u := p.baseURL + path
	if previous != "" {
		u += "?url=" + url.QueryEscape(previous)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, nil)
	if err != nil {
		return err
	}
	p.setHeaders(req)
	resp, err := p.http.Do(req)
	if err != nil {
		return fmt.Errorf("plex restore %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		if previous != "" && (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotFound) {
			// The previous candidate is gone (Plex rebuilt its artwork list).
			// Deleting the upload lets Plex fall back to its own choice.
			return p.RestoreArtwork(ctx, ratingKey, t, "")
		}
		return fmt.Errorf("plex restore %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (p *PlexWriter) newRequest(ctx context.Context, method, path string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, p.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	p.setHeaders(req)
	return req, nil
}

func (p *PlexWriter) setHeaders(req *http.Request) {
	req.Header.Set("X-Plex-Token", p.token)
	req.Header.Set("X-Plex-Client-Identifier", "silo-kometa-sync")
	req.Header.Set("X-Plex-Product", "Silo Plex Artwork Sync")
	req.Header.Set("Accept", "application/json")
}
