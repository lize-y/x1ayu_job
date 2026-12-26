package httpadmin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
)

// MenusPage 为菜单权限管理页面视图数据。
type MenusPage struct {
	BasePage
	Menus         []auth.Menu
	ParentOptions []auth.Menu
}

func (h *Handler) handleListMenus(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadMenusPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载菜单权限页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Menus})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "menus_tree"
	}
	h.renderMenusPage(w, r, fragment, http.StatusOK, page)
}

func (h *Handler) handleCreateMenu(w http.ResponseWriter, r *http.Request) {
	input, err := decodeMenuInput(r)
	if err != nil {
		h.respondMenusError(w, r, http.StatusBadRequest, "输入参数不合法，请检查后重试")
		return
	}

	menu, err := h.menus.CreateMenu(r.Context(), h.actor(r), input)
	if err != nil {
		h.logError(r.Context(), "创建菜单权限失败", err)
		status, message := errorMessageFor(err)
		h.respondMenusError(w, r, status, message)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusCreated, map[string]any{"data": menu})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadMenusPage(r, "菜单权限创建成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "创建菜单权限后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderMenusPage(w, r, "menus_tree", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/menus", http.StatusSeeOther)
}

func (h *Handler) respondMenusError(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "MENU_OPERATION_FAILED", message)
		return
	}
	page, err := h.loadMenusPage(r, "", message)
	if err != nil {
		h.logError(r.Context(), "加载菜单权限错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	fragment := ""
	renderStatus := status
	if isHXRequest(r) {
		fragment = "menus_tree"
		renderStatus = http.StatusOK
	}
	h.renderMenusPage(w, r, fragment, renderStatus, page)
}

func (h *Handler) loadMenusPage(r *http.Request, message, errorMessage string) (MenusPage, error) {
	base, err := h.basePage(r, "菜单权限")
	if err != nil {
		return MenusPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	tree, err := h.menus.ListTree(r.Context())
	if err != nil {
		return MenusPage{}, fmt.Errorf("admin: 查询菜单树失败: %w", err)
	}
	flat, err := h.menus.List(r.Context())
	if err != nil {
		return MenusPage{}, fmt.Errorf("admin: 查询菜单列表失败: %w", err)
	}

	parentOptions := make([]auth.Menu, 0, len(flat))
	for i := range flat {
		if flat[i].Type == auth.MenuTypeMenu {
			parentOptions = append(parentOptions, flat[i])
		}
	}
	return MenusPage{BasePage: base, Menus: tree, ParentOptions: parentOptions}, nil
}

func (h *Handler) renderMenusPage(w http.ResponseWriter, r *http.Request, fragment string, status int, page MenusPage) {
	if err := h.renderer.Render(w, "menus", fragment, status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func decodeMenuInput(r *http.Request) (auth.MenuInput, error) {
	if isJSONContent(r) {
		var payload struct {
			ParentID  *int64 `json:"parent_id"`
			Name      string `json:"name"`
			Type      string `json:"type"`
			PermCode  string `json:"perm_code"`
			Path      string `json:"path"`
			SortOrder int    `json:"sort_order"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return auth.MenuInput{}, err
		}
		return auth.MenuInput{
			ParentID:  payload.ParentID,
			Name:      payload.Name,
			Type:      payload.Type,
			PermCode:  payload.PermCode,
			Path:      payload.Path,
			SortOrder: payload.SortOrder,
		}, nil
	}

	if err := r.ParseForm(); err != nil {
		return auth.MenuInput{}, err
	}

	var parentID *int64
	if raw := strings.TrimSpace(r.PostFormValue("parent_id")); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			return auth.MenuInput{}, fmt.Errorf("无效的父节点 ID")
		}
		parentID = &id
	}

	sortOrder := 0
	if raw := strings.TrimSpace(r.PostFormValue("sort_order")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return auth.MenuInput{}, fmt.Errorf("无效的排序号")
		}
		sortOrder = parsed
	}

	return auth.MenuInput{
		ParentID:  parentID,
		Name:      r.PostFormValue("name"),
		Type:      r.PostFormValue("type"),
		PermCode:  r.PostFormValue("perm_code"),
		Path:      r.PostFormValue("path"),
		SortOrder: sortOrder,
	}, nil
}
