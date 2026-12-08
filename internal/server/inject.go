// Offline image patching (US-009): POST /api/v1/admin/inject accepts a
// multipart upload (the local file to inject) plus lab_id/mac/dest fields,
// clones the node's latest revision, patches the file into its disk image,
// and seals the result as a new revision. The endpoint is admin-gated and
// fails closed when no injector is configured. It is the server-side
// counterpart of labmanagerctl inject and is reusable by the drag-and-drop
// UI planned for US-012.
package server

import (
	"io/fs"
	"net/http"
	"strconv"
	"strings"

	"github.com/svyourmom/labmanager/internal/inject"
)

// maxInjectMemory bounds the in-memory multipart buffer; larger uploads are
// spooled to temporary files by the stdlib (the injected file can be large).
const maxInjectMemory = 32 << 20

// SetInjector installs the offline-injection service used by
// POST /api/v1/admin/inject. With no injector configured the endpoint
// refuses fail-closed (503).
func (s *Server) SetInjector(inj *inject.Service) { s.injector = inj }

// adminInject handles POST /api/v1/admin/inject (multipart/form-data):
//
//	file     the local file to inject (required)
//	lab_id   target lab (required)
//	mac      target node (required)
//	dest     absolute destination path inside the disk image (required)
//	src_mode octal permission bits for dest (optional; default 0644)
//
// On success the response is 201 with the new revision's identifiers and
// the patched artifact's digest.
func (s *Server) adminInject(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.injector == nil {
		writeAdminJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "imaging not configured on this labmanagerd",
		})
		return
	}
	if err := r.ParseMultipartForm(maxInjectMemory); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid multipart form: " + err.Error(),
		})
		return
	}
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}

	labID := strings.TrimSpace(r.FormValue("lab_id"))
	mac := strings.TrimSpace(r.FormValue("mac"))
	dest := strings.TrimSpace(r.FormValue("dest"))
	if labID == "" || mac == "" || dest == "" {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": "lab_id, mac, and dest are required",
		})
		return
	}

	srcMode := fs.FileMode(0o644)
	if v := strings.TrimSpace(r.FormValue("src_mode")); v != "" {
		u, err := strconv.ParseUint(v, 8, 32)
		if err != nil {
			writeAdminJSON(w, http.StatusBadRequest, map[string]string{
				"error": "src_mode must be octal (e.g. 0755)",
			})
			return
		}
		srcMode = fs.FileMode(u)
	}

	fh, _, err := r.FormFile("file")
	if err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": `missing "file" part`,
		})
		return
	}
	defer fh.Close()

	res, err := s.injector.Inject(r.Context(), inject.Request{
		LabID:   labID,
		MAC:     mac,
		Dest:    dest,
		Src:     fh,
		SrcMode: srcMode,
	})
	if err != nil {
		adminError(w, err)
		return
	}
	writeAdminJSON(w, http.StatusCreated, res)
}
