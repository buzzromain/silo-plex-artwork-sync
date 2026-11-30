package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
)

// previewForm starts a preview: the normal sync pipeline with every write
// disabled, including the sync state used for change detection.
func (r *routesServer) previewForm(req *pluginv1.HandleHTTPRequest) *pluginv1.HandleHTTPResponse {
	form, err := url.ParseQuery(string(req.GetBody()))
	if err != nil {
		return htmlMessage(http.StatusBadRequest, "Could not read the form.")
	}
	if subtle.ConstantTimeCompare([]byte(form.Get("token")), []byte(r.p.token())) != 1 {
		return htmlMessage(http.StatusForbidden, "This form has expired. Reload the status page and try again.")
	}
	if r.p.isRunning() {
		return htmlMessage(http.StatusConflict, "A run is already in progress. Wait for it to finish, then preview again.")
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), maxRunTime)
		defer cancel()
		if _, err := r.p.runPreview(ctx); err != nil && !errors.Is(err, errBusy) {
			r.p.log.Error("preview failed", "error", err)
		}
	}()
	r.p.log.Info("preview started from the status page")
	return htmlMessage(http.StatusAccepted, "Preview started in the background. It writes nothing; results appear on the status page.")
}

// runForm starts a real sync. When the global Dry run setting is on, the run
// follows the same no-write path and says so.
func (r *routesServer) runForm(req *pluginv1.HandleHTTPRequest) *pluginv1.HandleHTTPResponse {
	form, err := url.ParseQuery(string(req.GetBody()))
	if err != nil {
		return htmlMessage(http.StatusBadRequest, "Could not read the form.")
	}
	if subtle.ConstantTimeCompare([]byte(form.Get("token")), []byte(r.p.token())) != 1 {
		return htmlMessage(http.StatusForbidden, "This form has expired. Reload the status page and try again.")
	}
	if r.p.isRunning() {
		return htmlMessage(http.StatusConflict, "A run is already in progress. Wait for it to finish, then run again.")
	}
	dry := r.p.config().DryRun
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), maxRunTime)
		defer cancel()
		if _, err := r.p.runSync(ctx, "status page"); err != nil && !errors.Is(err, errBusy) {
			r.p.log.Error("status-page sync failed", "error", err)
		}
	}()
	if dry {
		r.p.log.Info("sync started from the status page as a dry run (global Dry run is on)")
		return htmlMessage(http.StatusAccepted, "Dry run started in the background. The global Dry run setting is on, so nothing will be written.")
	}
	r.p.log.Info("sync started from the status page")
	return htmlMessage(http.StatusAccepted, "Sync started in the background. Results appear on the status page.")
}

// approvePlexForm records that the user reviewed a preview of the current
// scope and allows real runs to write into Plex. Any change to the direction,
// libraries, artwork types or conflict policy invalidates the approval.
func (r *routesServer) approvePlexForm(req *pluginv1.HandleHTTPRequest) *pluginv1.HandleHTTPResponse {
	form, err := url.ParseQuery(string(req.GetBody()))
	if err != nil {
		return htmlMessage(http.StatusBadRequest, "Could not read the form.")
	}
	if subtle.ConstantTimeCompare([]byte(form.Get("token")), []byte(r.p.token())) != 1 {
		return htmlMessage(http.StatusForbidden, "This form has expired. Reload the status page and try again.")
	}
	if form.Get("confirm") != "on" {
		return htmlMessage(http.StatusBadRequest, "Tick the confirmation box after reviewing the preview.")
	}
	cfg := r.p.config()
	if !cfg.WritesToPlex() {
		return htmlMessage(http.StatusBadRequest, "Plex writes are turned off in the plugin settings.")
	}
	host := sdkruntime.Host()
	if host == nil {
		return htmlMessage(http.StatusServiceUnavailable, "Silo host connection is not ready yet. Try again in a moment.")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	policy, err := loadPolicy(ctx, host)
	if err != nil {
		return htmlMessage(http.StatusInternalServerError, "Couldn't read the library selection: "+err.Error())
	}
	sig := plexWriteSignature(cfg, policy.IDs)
	preview, ok, err := r.p.cachedPreview(ctx, host)
	if err != nil {
		return htmlMessage(http.StatusInternalServerError, "Couldn't read the preview: "+err.Error())
	}
	if !ok || !preview.Meta.DryRun || preview.Meta.Signature != sig || preview.Meta.Total == 0 {
		return htmlMessage(http.StatusConflict, "Run Preview changes for this exact scope first, then confirm.")
	}
	if page := buildPreviewPage(preview, previewFilter{}, 1); page.PlexPending == 0 {
		return htmlMessage(http.StatusConflict, "The reviewed preview plans no artwork writes to Plex, so there is nothing to approve.")
	}
	meta, err := readMeta(ctx, host)
	if err != nil {
		return htmlMessage(http.StatusInternalServerError, "Couldn't read the saved approval: "+err.Error())
	}
	meta.PlexWriteApproval = sig
	if err := writeMeta(ctx, host, meta); err != nil {
		return htmlMessage(http.StatusInternalServerError, "Couldn't save the approval: "+err.Error())
	}
	r.p.log.Info("Plex artwork writes approved from the status page")
	return htmlMessage(http.StatusOK, "Plex writes approved for this scope. Run sync to apply the reviewed plan.")
}

// revertPlexForm restores the Plex artwork recorded before this plugin's
// writes. The selection is restored, not the image bytes.
func (r *routesServer) revertPlexForm(req *pluginv1.HandleHTTPRequest) *pluginv1.HandleHTTPResponse {
	form, err := url.ParseQuery(string(req.GetBody()))
	if err != nil {
		return htmlMessage(http.StatusBadRequest, "Could not read the form.")
	}
	if subtle.ConstantTimeCompare([]byte(form.Get("token")), []byte(r.p.token())) != 1 {
		return htmlMessage(http.StatusForbidden, "This form has expired. Reload the status page and try again.")
	}
	if form.Get("confirm") != "on" {
		return htmlMessage(http.StatusBadRequest, "Tick the confirmation box first.")
	}
	sections := map[string]bool{}
	for _, id := range form["library"] {
		if id = strings.TrimSpace(id); id != "" {
			sections[id] = true
		}
	}
	if len(sections) == 0 {
		return htmlMessage(http.StatusBadRequest, "Choose at least one library to restore.")
	}
	if r.p.isRunning() {
		return htmlMessage(http.StatusConflict, "A run is already in progress. Wait for it to finish, then revert.")
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), maxRunTime)
		defer cancel()
		if _, err := r.p.restorePlexArtwork(ctx, sections); err != nil && !errors.Is(err, errBusy) {
			r.p.log.Error("Plex artwork revert failed", "error", err)
		}
	}()
	r.p.log.Info("Plex artwork revert started from the status page")
	return htmlMessage(http.StatusAccepted, "Restore started in the background. Progress appears on the status page.")
}

// isRunning reports whether a run already holds the plugin.
func (p *plugin) isRunning() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}
