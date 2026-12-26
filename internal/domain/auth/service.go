package auth

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

// UserStore 为用户管理服务依赖的最小持久层接口。
type UserStore interface {
	CreateUser(ctx context.Context, username, displayName, passwordHash string, roleIDs []int64) (User, error)
	ListUsers(ctx context.Context) ([]User, error)
	AssignRoles(ctx context.Context, userID int64, roleIDs []int64) error
}

// RoleStore 为角色管理服务依赖的最小持久层接口。
type RoleStore interface {
	CreateRole(ctx context.Context, code, name, description string) (Role, error)
	ListRoles(ctx context.Context) ([]Role, error)
	AssignMenus(ctx context.Context, roleID int64, menuIDs []int64) error
}

// MenuStore 为菜单管理服务依赖的最小持久层接口。
type MenuStore interface {
	CreateMenu(ctx context.Context, input MenuInput) (Menu, error)
	ListMenus(ctx context.Context) ([]Menu, error)
}

// CreateUserInput 表示创建用户请求参数。
type CreateUserInput struct {
	Username    string
	DisplayName string
	Password    string
	RoleIDs     []int64
}

// RoleInput 表示创建角色请求参数。
type RoleInput struct {
	Code        string
	Name        string
	Description string
}

// UserService 提供用户创建、查询与角色分配服务。
type UserService struct {
	store UserStore
	audit AuditRecorder
}

// NewUserService 创建用户管理服务。
func NewUserService(store UserStore, recorder AuditRecorder) *UserService {
	return &UserService{store: store, audit: recorder}
}

// CreateUser 创建用户、哈希密码并写入审计日志。
func (s *UserService) CreateUser(ctx context.Context, actor Actor, input CreateUserInput) (User, error) {
	username := strings.TrimSpace(input.Username)
	if username == "" {
		return User{}, errors.New("auth: 用户名不能为空")
	}
	if len(input.Password) < 8 {
		return User{}, errors.New("auth: 密码长度不能少于 8 位")
	}
	displayName := strings.TrimSpace(input.DisplayName)
	if displayName == "" {
		displayName = username
	}

	passwordHash, err := HashPassword(input.Password)
	if err != nil {
		return User{}, err
	}
	user, err := s.store.CreateUser(ctx, username, displayName, passwordHash, input.RoleIDs)
	if err != nil {
		return User{}, err
	}

	if err := s.record(ctx, actor, audit.Entry{
		Action:     "user.create",
		TargetType: "user",
		TargetID:   strconv.FormatInt(user.ID, 10),
		Detail: map[string]any{
			"username":     user.Username,
			"display_name": user.DisplayName,
			"role_ids":     input.RoleIDs,
		},
	}); err != nil {
		return User{}, err
	}
	return user, nil
}

// ListUsers 查询全部用户。
func (s *UserService) ListUsers(ctx context.Context) ([]User, error) {
	return s.store.ListUsers(ctx)
}

// AssignRoles 覆盖式分配用户角色并写入审计日志。
func (s *UserService) AssignRoles(ctx context.Context, actor Actor, userID int64, roleIDs []int64) error {
	if err := s.store.AssignRoles(ctx, userID, roleIDs); err != nil {
		return err
	}
	return s.record(ctx, actor, audit.Entry{
		Action:     "user.assign_roles",
		TargetType: "user",
		TargetID:   strconv.FormatInt(userID, 10),
		Detail:     map[string]any{"role_ids": roleIDs},
	})
}

// RoleService 提供角色创建、查询与菜单按钮权限绑定服务。
type RoleService struct {
	store RoleStore
	audit AuditRecorder
}

// NewRoleService 创建角色管理服务。
func NewRoleService(store RoleStore, recorder AuditRecorder) *RoleService {
	return &RoleService{store: store, audit: recorder}
}

// CreateRole 创建角色并写入审计日志。
func (s *RoleService) CreateRole(ctx context.Context, actor Actor, input RoleInput) (Role, error) {
	code := strings.TrimSpace(input.Code)
	name := strings.TrimSpace(input.Name)
	if code == "" || name == "" {
		return Role{}, errors.New("auth: 角色编码与名称不能为空")
	}
	role, err := s.store.CreateRole(ctx, code, name, strings.TrimSpace(input.Description))
	if err != nil {
		return Role{}, err
	}
	if err := s.record(ctx, actor, audit.Entry{
		Action:     "role.create",
		TargetType: "role",
		TargetID:   strconv.FormatInt(role.ID, 10),
		Detail: map[string]any{
			"code": role.Code,
			"name": role.Name,
		},
	}); err != nil {
		return Role{}, err
	}
	return role, nil
}

// ListRoles 查询全部角色。
func (s *RoleService) ListRoles(ctx context.Context) ([]Role, error) {
	return s.store.ListRoles(ctx)
}

// AssignMenus 覆盖式绑定角色菜单与按钮权限并写入审计日志。
func (s *RoleService) AssignMenus(ctx context.Context, actor Actor, roleID int64, menuIDs []int64) error {
	if err := s.store.AssignMenus(ctx, roleID, menuIDs); err != nil {
		return err
	}
	return s.record(ctx, actor, audit.Entry{
		Action:     "role.assign_menus",
		TargetType: "role",
		TargetID:   strconv.FormatInt(roleID, 10),
		Detail:     map[string]any{"menu_ids": menuIDs},
	})
}

// MenuService 提供菜单与按钮权限的创建、查询及树形结构组装服务。
type MenuService struct {
	store MenuStore
	audit AuditRecorder
}

// NewMenuService 创建菜单权限管理服务。
func NewMenuService(store MenuStore, recorder AuditRecorder) *MenuService {
	return &MenuService{store: store, audit: recorder}
}

// CreateMenu 创建菜单或按钮权限节点并写入审计日志。
func (s *MenuService) CreateMenu(ctx context.Context, actor Actor, input MenuInput) (Menu, error) {
	if strings.TrimSpace(input.Name) == "" {
		return Menu{}, errors.New("auth: 菜单名称不能为空")
	}
	if strings.TrimSpace(input.PermCode) == "" {
		return Menu{}, errors.New("auth: 权限码不能为空")
	}
	if input.Type != MenuTypeMenu && input.Type != MenuTypeButton {
		return Menu{}, errors.New("auth: 菜单类型必须为 MENU 或 BUTTON")
	}
	if input.Type == MenuTypeMenu && strings.TrimSpace(input.Path) == "" {
		return Menu{}, errors.New("auth: MENU 类型必须填写路径")
	}

	normalized := MenuInput{
		ParentID:  input.ParentID,
		Name:      strings.TrimSpace(input.Name),
		Type:      input.Type,
		PermCode:  strings.TrimSpace(input.PermCode),
		Path:      strings.TrimSpace(input.Path),
		SortOrder: input.SortOrder,
	}
	menu, err := s.store.CreateMenu(ctx, normalized)
	if err != nil {
		return Menu{}, err
	}
	if err := s.record(ctx, actor, audit.Entry{
		Action:     "menu.create",
		TargetType: "menu",
		TargetID:   strconv.FormatInt(menu.ID, 10),
		Detail: map[string]any{
			"name":      menu.Name,
			"type":      menu.Type,
			"perm_code": menu.PermCode,
			"path":      menu.Path,
		},
	}); err != nil {
		return Menu{}, err
	}
	return menu, nil
}

// List 查询扁平菜单与按钮权限列表。
func (s *MenuService) List(ctx context.Context) ([]Menu, error) {
	return s.store.ListMenus(ctx)
}

// ListTree 查询并组装树形菜单与按钮权限结构。
func (s *MenuService) ListTree(ctx context.Context) ([]Menu, error) {
	flat, err := s.store.ListMenus(ctx)
	if err != nil {
		return nil, err
	}
	return BuildMenuTree(flat), nil
}

func (s *UserService) record(ctx context.Context, actor Actor, entry audit.Entry) error {
	return recordAudit(ctx, s.audit, actor, entry)
}

func (s *RoleService) record(ctx context.Context, actor Actor, entry audit.Entry) error {
	return recordAudit(ctx, s.audit, actor, entry)
}

func (s *MenuService) record(ctx context.Context, actor Actor, entry audit.Entry) error {
	return recordAudit(ctx, s.audit, actor, entry)
}

func recordAudit(ctx context.Context, recorder AuditRecorder, actor Actor, entry audit.Entry) error {
	if recorder == nil {
		return errors.New("auth: 未配置审计记录器")
	}
	entry.ActorUserID = actor.UserID
	entry.ActorUsername = actor.Username
	if entry.TraceID == "" {
		entry.TraceID = actor.TraceID
	}
	if entry.TraceID == "" {
		entry.TraceID = observability.TraceIDFromContext(ctx)
	}
	if err := recorder.Record(ctx, entry); err != nil {
		return fmt.Errorf("auth: 记录审计日志失败: %w", err)
	}
	return nil
}
