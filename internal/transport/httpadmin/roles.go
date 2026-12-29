package httpadmin

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
)

// RolesPage 为角色管理页面视图数据。
type RolesPage struct {
	BasePage
	Roles      []auth.Role
	PermGroups []perm.Group
}

func (h *Handler) handleListRoles(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadRolesPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载角色管理页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Roles})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "roles_table"
	}
	h.renderRolesPage(w, r, fragment, http.StatusOK, page)
}

func (h *Handler) handleCreateRole(w http.ResponseWriter, r *http.Request) {
	input, err := decodeRoleInput(r)
	if err != nil {
		h.respondRolesError(w, r, http.StatusBadRequest, "输入参数不合法，请检查后重试")
		return
	}

	role, err := h.roles.CreateRole(r.Context(), h.actor(r), input)
	if err != nil {
		h.logError(r.Context(), "创建角色失败", err)
		status, message := errorMessageFor(err)
		h.respondRolesError(w, r, status, message)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusCreated, map[string]any{"data": role})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadRolesPage(r, "角色创建成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "创建角色后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderRolesPage(w, r, "roles_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/roles", http.StatusSeeOther)
}

func (h *Handler) handleAssignRolePermissions(w http.ResponseWriter, r *http.Request) {
	roleID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || roleID <= 0 {
		h.respondRolesError(w, r, http.StatusBadRequest, "角色 ID 不合法")
		return
	}

	permCodes, err := decodeStringList(r, "perm_codes", "perm_codes")
	if err != nil {
		h.respondRolesError(w, r, http.StatusBadRequest, "权限参数不合法")
		return
	}

	if err := h.roles.AssignPermissions(r.Context(), h.actor(r), roleID, permCodes); err != nil {
		h.logError(r.Context(), "分配角色权限失败", err)
		status, message := errorMessageFor(err)
		h.respondRolesError(w, r, status, message)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadRolesPage(r, "权限绑定成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "分配权限后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderRolesPage(w, r, "roles_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/roles", http.StatusSeeOther)
}

func (h *Handler) respondRolesError(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "ROLE_OPERATION_FAILED", message)
		return
	}
	page, err := h.loadRolesPage(r, "", message)
	if err != nil {
		h.logError(r.Context(), "加载角色管理错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	fragment := ""
	renderStatus := status
	if isHXRequest(r) {
		fragment = "roles_table"
		renderStatus = http.StatusOK
	}
	h.renderRolesPage(w, r, fragment, renderStatus, page)
}

func (h *Handler) loadRolesPage(r *http.Request, message, errorMessage string) (RolesPage, error) {
	base, err := h.basePage(r, "角色管理")
	if err != nil {
		return RolesPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	roles, err := h.roles.ListRoles(r.Context())
	if err != nil {
		return RolesPage{}, fmt.Errorf("admin: 查询角色列表失败: %w", err)
	}
	return RolesPage{BasePage: base, Roles: roles, PermGroups: perm.Catalog()}, nil
}

func (h *Handler) renderRolesPage(w http.ResponseWriter, r *http.Request, fragment string, status int, page RolesPage) {
	if err := h.renderer.Render(w, "roles", fragment, status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func decodeRoleInput(r *http.Request) (auth.RoleInput, error) {
	if isJSONContent(r) {
		var payload struct {
			Code        string `json:"code"`
			Name        string `json:"name"`
			Description string `json:"description"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return auth.RoleInput{}, err
		}
		return auth.RoleInput{Code: payload.Code, Name: payload.Name, Description: payload.Description}, nil
	}
	if err := r.ParseForm(); err != nil {
		return auth.RoleInput{}, err
	}
	return auth.RoleInput{
		Code:        r.PostFormValue("code"),
		Name:        r.PostFormValue("name"),
		Description: r.PostFormValue("description"),
	}, nil
}

// decodeStringList 解析表单多选或 JSON 请求体中的字符串列表字段（如权限码集合）。
func decodeStringList(r *http.Request, formKey, jsonKey string) ([]string, error) {
	if isJSONContent(r) {
		var payload map[string][]string
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, err
		}
		values, ok := payload[jsonKey]
		if !ok {
			return nil, errors.New("缺少权限码列表字段")
		}
		return values, nil
	}
	if err := r.ParseForm(); err != nil {
		return nil, err
	}
	return append([]string(nil), r.PostForm[formKey]...), nil
}
