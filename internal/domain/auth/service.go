package auth

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/domain/audit"
	"github.com/lize-y/x1ayu_job/internal/domain/perm"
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
	AssignPermissions(ctx context.Context, roleID int64, permCodes []string) error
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

// RoleService 提供角色创建、查询与静态权限码分配服务。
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

// AssignPermissions 校验并覆盖式绑定角色权限码集合，同时写入审计日志。
func (s *RoleService) AssignPermissions(ctx context.Context, actor Actor, roleID int64, permCodes []string) error {
	normalized, err := normalizePermCodes(permCodes)
	if err != nil {
		return err
	}
	if err := s.store.AssignPermissions(ctx, roleID, normalized); err != nil {
		return err
	}
	return s.record(ctx, actor, audit.Entry{
		Action:     "role.assign_permissions",
		TargetType: "role",
		TargetID:   strconv.FormatInt(roleID, 10),
		Detail:     map[string]any{"perm_codes": normalized},
	})
}

func normalizePermCodes(raw []string) ([]string, error) {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		code := strings.TrimSpace(item)
		if code == "" {
			continue
		}
		if !perm.IsValid(code) {
			return nil, fmt.Errorf("%w: %q", ErrInvalidPermission, code)
		}
		if _, dup := seen[code]; dup {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	sort.Strings(out)
	return out, nil
}

func (s *UserService) record(ctx context.Context, actor Actor, entry audit.Entry) error {
	return recordAdminAudit(ctx, s.audit, actor, entry)
}

func (s *RoleService) record(ctx context.Context, actor Actor, entry audit.Entry) error {
	return recordAdminAudit(ctx, s.audit, actor, entry)
}

func recordAdminAudit(ctx context.Context, recorder AuditRecorder, actor Actor, entry audit.Entry) error {
	if recorder == nil {
		return nil
	}
	entry.ActorUserID = actor.UserID
	entry.ActorUsername = actor.Username
	entry.TraceID = actor.TraceID
	if entry.TraceID == "" {
		entry.TraceID = observability.TraceIDFromContext(ctx)
	}
	if err := recorder.Record(ctx, entry); err != nil {
		return fmt.Errorf("auth: 记录审计日志失败: %w", err)
	}
	return nil
}
