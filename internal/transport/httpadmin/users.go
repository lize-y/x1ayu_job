package httpadmin

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/lize-y/x1ayu_job/internal/domain/auth"
)

// UsersPage 为用户管理页面视图数据。
type UsersPage struct {
	BasePage
	Users []auth.User
	Roles []auth.Role
}

func (h *Handler) handleListUsers(w http.ResponseWriter, r *http.Request) {
	page, err := h.loadUsersPage(r, "", "")
	if err != nil {
		h.logError(r.Context(), "加载用户管理页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]any{"data": page.Users})
		return
	}
	fragment := ""
	if isHXRequest(r) {
		fragment = "users_table"
	}
	h.renderUsersPage(w, r, fragment, http.StatusOK, page)
}

func (h *Handler) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	input, err := decodeCreateUserInput(r)
	if err != nil {
		h.respondUsersError(w, r, http.StatusBadRequest, "输入参数不合法，请检查后重试")
		return
	}

	user, err := h.users.CreateUser(r.Context(), h.actor(r), input)
	if err != nil {
		h.logError(r.Context(), "创建用户失败", err)
		status, message := errorMessageFor(err)
		h.respondUsersError(w, r, status, message)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusCreated, map[string]any{"data": user})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadUsersPage(r, "用户创建成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "创建用户后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderUsersPage(w, r, "users_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/users", http.StatusSeeOther)
}

func (h *Handler) handleAssignUserRoles(w http.ResponseWriter, r *http.Request) {
	userID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || userID <= 0 {
		h.respondUsersError(w, r, http.StatusBadRequest, "用户 ID 不合法")
		return
	}

	roleIDs, err := decodeIDList(r, "role_ids", "role_ids")
	if err != nil {
		h.respondUsersError(w, r, http.StatusBadRequest, "角色参数不合法")
		return
	}

	if err := h.users.AssignRoles(r.Context(), h.actor(r), userID, roleIDs); err != nil {
		h.logError(r.Context(), "分配用户角色失败", err)
		status, message := errorMessageFor(err)
		h.respondUsersError(w, r, status, message)
		return
	}

	if isAPIRequest(r) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	if isHXRequest(r) {
		page, loadErr := h.loadUsersPage(r, "角色分配成功", "")
		if loadErr != nil {
			h.logError(r.Context(), "分配角色后加载页面失败", loadErr)
			writeGenericError(w, r, http.StatusInternalServerError)
			return
		}
		h.renderUsersPage(w, r, "users_table", http.StatusOK, page)
		return
	}
	http.Redirect(w, r, "/users", http.StatusSeeOther)
}

func (h *Handler) respondUsersError(w http.ResponseWriter, r *http.Request, status int, message string) {
	if isAPIRequest(r) {
		writeJSONError(w, status, "USER_OPERATION_FAILED", message)
		return
	}
	page, err := h.loadUsersPage(r, "", message)
	if err != nil {
		h.logError(r.Context(), "加载用户管理错误页面失败", err)
		writeGenericError(w, r, http.StatusInternalServerError)
		return
	}
	fragment := ""
	renderStatus := status
	if isHXRequest(r) {
		fragment = "users_table"
		renderStatus = http.StatusOK
	}
	h.renderUsersPage(w, r, fragment, renderStatus, page)
}

func (h *Handler) loadUsersPage(r *http.Request, message, errorMessage string) (UsersPage, error) {
	base, err := h.basePage(r, "用户管理")
	if err != nil {
		return UsersPage{}, err
	}
	base.Message = message
	base.Error = errorMessage

	users, err := h.users.ListUsers(r.Context())
	if err != nil {
		return UsersPage{}, fmt.Errorf("admin: 查询用户列表失败: %w", err)
	}
	roles, err := h.roles.ListRoles(r.Context())
	if err != nil {
		return UsersPage{}, fmt.Errorf("admin: 查询角色列表失败: %w", err)
	}
	return UsersPage{BasePage: base, Users: users, Roles: roles}, nil
}

func (h *Handler) renderUsersPage(w http.ResponseWriter, r *http.Request, fragment string, status int, page UsersPage) {
	if err := h.renderer.Render(w, "users", fragment, status, page); err != nil {
		h.renderFailed(r.Context(), err)
		writeGenericError(w, r, http.StatusInternalServerError)
	}
}

func decodeCreateUserInput(r *http.Request) (auth.CreateUserInput, error) {
	if isJSONContent(r) {
		var payload struct {
			Username    string  `json:"username"`
			DisplayName string  `json:"display_name"`
			Password    string  `json:"password"`
			RoleIDs     []int64 `json:"role_ids"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return auth.CreateUserInput{}, err
		}
		return auth.CreateUserInput{
			Username:    payload.Username,
			DisplayName: payload.DisplayName,
			Password:    payload.Password,
			RoleIDs:     payload.RoleIDs,
		}, nil
	}
	if err := r.ParseForm(); err != nil {
		return auth.CreateUserInput{}, err
	}
	roleIDs, err := parseIDs(r.PostForm["role_ids"])
	if err != nil {
		return auth.CreateUserInput{}, err
	}
	return auth.CreateUserInput{
		Username:    r.PostFormValue("username"),
		DisplayName: r.PostFormValue("display_name"),
		Password:    r.PostFormValue("password"),
		RoleIDs:     roleIDs,
	}, nil
}

// decodeIDList 解析表单或 JSON 中的 ID 列表字段。
func decodeIDList(r *http.Request, formKey, jsonKey string) ([]int64, error) {
	if isJSONContent(r) {
		var payload map[string][]int64
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, err
		}
		ids, ok := payload[jsonKey]
		if !ok {
			return nil, errors.New("缺少 ID 列表字段")
		}
		return ids, nil
	}
	if err := r.ParseForm(); err != nil {
		return nil, err
	}
	return parseIDs(r.PostForm[formKey])
}
