package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/imagevariant"
	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtimehost"
)

// mediaLister is the runtime-host subset used to read Silo's catalog artwork.
type mediaLister interface {
	ListLibraryMedia(ctx context.Context, req runtimehost.ListLibraryMediaRequest) (*runtimehost.ListLibraryMediaResponse, error)
	ResolveCatalogImageURLs(ctx context.Context, paths []string, variant string) (map[string]string, error)
}

// siloArtRef is one Silo artwork: a stable reference used to detect changes
// and a short-lived fetchable URL used to download the bytes.
type siloArtRef struct {
	Ref string
	URL string
}

type siloArtSet struct {
	Poster   siloArtRef
	Backdrop siloArtRef
	Logo     siloArtRef
	Seasons  map[int]siloArtRef
}

func (a *siloArtSet) season(number int) siloArtRef {
	if a == nil || a.Seasons == nil {
		return siloArtRef{}
	}
	return a.Seasons[number]
}

// siloArtRefFromURL fingerprints a presigned Silo URL by its path. Silo
// revisions the artwork path when the image changes, and only the query
// carries the short-lived signature, so the path is stable per image.
func siloArtRefFromURL(raw string) siloArtRef {
	if raw == "" {
		return siloArtRef{}
	}
	if strings.HasPrefix(raw, "data:") {
		sum := sha256.Sum256([]byte(raw))
		return siloArtRef{Ref: "data:sha256:" + hex.EncodeToString(sum[:]), URL: raw}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return siloArtRef{Ref: raw, URL: raw}
	}
	stable := *u
	stable.RawQuery, stable.Fragment, stable.User = "", "", nil
	return siloArtRef{Ref: stable.String(), URL: raw}
}

// catalogArtwork reads the item's currently selected artwork. The URLs are
// presigned and short-lived; the path part is the stable reference.
func (s *SiloClient) CatalogArtwork(ctx context.Context, contentID string) (siloArtSet, error) {
	profile, err := s.viewerProfile(ctx)
	if err != nil {
		return siloArtSet{}, err
	}
	var out struct {
		PosterURL   string `json:"poster_url"`
		BackdropURL string `json:"backdrop_url"`
		LogoURL     string `json:"logo_url"`
	}
	err = s.do(ctx, request{method: http.MethodGet, path: "/catalog/items/" + url.PathEscape(contentID),
		profileID: profile, out: &out})
	if err != nil {
		return siloArtSet{}, err
	}
	return siloArtSet{
		Poster:   siloArtRefFromURL(out.PosterURL),
		Backdrop: siloArtRefFromURL(out.BackdropURL),
		Logo:     siloArtRefFromURL(out.LogoURL),
	}, nil
}

// SeriesSeasonArtwork reads each season's current poster URL, keyed by season
// number. Season 0 is Specials.
func (s *SiloClient) SeriesSeasonArtwork(ctx context.Context, seriesID string) (map[int]string, error) {
	profile, err := s.viewerProfile(ctx)
	if err != nil {
		return nil, err
	}
	var out struct {
		Items []struct {
			SeasonNumber int    `json:"season_number"`
			PosterURL    string `json:"poster_url"`
		} `json:"items"`
	}
	err = s.do(ctx, request{method: http.MethodGet,
		path:      "/catalog/series/" + url.PathEscape(seriesID) + "/seasons?include_artwork=true",
		profileID: profile, out: &out})
	if err != nil {
		return nil, err
	}
	seasons := make(map[int]string, len(out.Items))
	for _, it := range out.Items {
		if it.PosterURL != "" {
			seasons[it.SeasonNumber] = it.PosterURL
		}
	}
	return seasons, nil
}

// FetchImage downloads one Silo artwork URL. The API key is only sent back to
// Silo's own host; presigned and provider URLs are fetched without it.
func (s *SiloClient) FetchImage(ctx context.Context, target string) ([]byte, error) {
	if target == "" {
		return nil, errors.New("empty image URL")
	}
	if strings.HasPrefix(target, "data:") {
		comma := strings.IndexByte(target, ',')
		if comma < 0 || !strings.Contains(target[:comma], ";base64") {
			return nil, errors.New("unsupported data: URI")
		}
		return base64.StdEncoding.DecodeString(target[comma+1:])
	}
	raw := target
	if strings.HasPrefix(raw, "/") {
		raw = s.baseURL + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported image scheme %q", u.Scheme)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "image/*")
	if base, err := url.Parse(s.baseURL); err == nil && base.Host == u.Host {
		req.Header.Set("Authorization", "Bearer "+s.apiKey)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch Silo image: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch Silo image: HTTP %d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 40<<20))
}

// collectSiloArtwork reads the artwork of every Silo item an outbound run may
// push. Posters and backdrops come from the catalog listing; logos and season
// posters come from the item and season routes.
func (s *syncer) collectSiloArtwork(ctx context.Context, items []outboundItem) (map[string]*siloArtSet, error) {
	sets := make(map[string]*siloArtSet, len(items))
	if s.media == nil {
		return sets, errors.New("Silo catalog media listing is unavailable")
	}
	needPoster, needBackdrop := !s.cfg.NoPosters, s.cfg.SyncBackdrops
	needLogo, needSeasons := s.cfg.SyncLogos, s.cfg.SyncSeasonPosters

	paths := map[string]struct {
		contentID string
		t         ArtworkType
	}{}
	libs := map[string]bool{}
	for _, it := range items {
		sets[it.ContentID] = &siloArtSet{Seasons: map[int]siloArtRef{}}
		if it.SiloLib != "" {
			libs[it.SiloLib] = true
		}
	}
	var libraryIDs []string
	for id := range libs {
		libraryIDs = append(libraryIDs, id)
	}
	if needPoster || needBackdrop {
		for _, libID := range libraryIDs {
			token := ""
			for {
				resp, err := s.media.ListLibraryMedia(ctx, runtimehost.ListLibraryMediaRequest{
					LibraryIDs: []string{libID}, PageSize: 500, PageToken: token,
				})
				if err != nil {
					return sets, fmt.Errorf("list Silo library media: %w", err)
				}
				for _, it := range resp.Items {
					set := sets[it.MediaID]
					if set == nil {
						continue
					}
					if needPoster && it.PosterURL != "" {
						set.Poster = siloArtRef{Ref: it.PosterURL}
						paths[it.PosterURL] = struct {
							contentID string
							t         ArtworkType
						}{it.MediaID, ArtPoster}
					}
					if needBackdrop && it.BackdropURL != "" {
						set.Backdrop = siloArtRef{Ref: it.BackdropURL}
						paths[it.BackdropURL] = struct {
							contentID string
							t         ArtworkType
						}{it.MediaID, ArtBackdrop}
					}
				}
				token = resp.NextPageToken
				if token == "" {
					break
				}
			}
		}
	}

	if len(paths) > 0 {
		var list []string
		for p := range paths {
			list = append(list, p)
		}
		for start := 0; start < len(list); start += 100 {
			end := min(start+100, len(list))
			resolved, err := s.media.ResolveCatalogImageURLs(ctx, list[start:end], imagevariant.Original)
			if err != nil {
				return sets, fmt.Errorf("resolve Silo image URLs: %w", err)
			}
			for _, p := range list[start:end] {
				if raw := resolved[p]; raw != "" {
					ref := siloArtRefFromURL(raw)
					if info, ok := paths[p]; ok {
						if set := sets[info.contentID]; set != nil {
							if info.t == ArtPoster {
								set.Poster = ref
							} else {
								set.Backdrop = ref
							}
						}
					}
				}
			}
		}
	}

	// Items missing from the listing (or with no library id) read their detail
	// once; it also carries the logo.
	for _, it := range items {
		set := sets[it.ContentID]
		if set == nil {
			continue
		}
		missing := (needPoster && set.Poster.URL == "") || (needBackdrop && set.Backdrop.URL == "") || needLogo
		if !missing {
			continue
		}
		art, err := s.silo.CatalogArtwork(ctx, it.ContentID)
		if err != nil {
			s.addError("%s: read Silo artwork: %v", it.Title, err)
			s.record(Change{Media: it.Title, Library: it.Section.Title, ArtworkType: string(ArtBackdrop),
				Status: ChangeError, Action: "skip", Limitation: err.Error()})
			continue
		}
		if needPoster && set.Poster.URL == "" {
			set.Poster = art.Poster
		}
		if needBackdrop && set.Backdrop.URL == "" {
			set.Backdrop = art.Backdrop
		}
		if needLogo {
			set.Logo = art.Logo
		}
	}

	if needSeasons {
		for _, it := range items {
			if it.MediaType != "tv" {
				continue
			}
			urls, err := s.silo.SeriesSeasonArtwork(ctx, it.ContentID)
			if err != nil {
				s.artworkError(ArtSeasonPoster, "%s: read Silo seasons: %v", it.Title, err)
				continue
			}
			set := sets[it.ContentID]
			for number, raw := range urls {
				set.Seasons[number] = siloArtRefFromURL(raw)
			}
		}
	}
	return sets, nil
}
