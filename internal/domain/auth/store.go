package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lize-y/x1ayu_job/internal/platform/observability"
)

const (
	queryUserAuthByUsername = `
SELECT id, username, display_name, password_hash, status
FROM users
WHERE username = $1
`
	queryInsertSession = `
INSERT INTO user_sessions (user_id, token_hash, csrf_token, expires_at)
VALUES ($1, $2, $3, $4)
`
	querySessionByHash = `
SELECT s.user_id, u.username, u.display_name, u.status, s.csrf_token, s.expires_at
FROM user_sessions s
JOIN users u ON u.id = s.user_id
WHERE s.token_hash = $1
`
	queryDeleteSession = `DELETE FROM user_sessions WHERE token_hash = $1`
	queryPermissions   = `
SELECT DISTINCT m.perm_code
FROM menus m
JOIN role_menus rm ON rm.menu_id = m.id
JOIN user_roles ur ON ur.role_id = rm.role_id
JOIN roles r ON r.id = ur.role_id
WHERE ur.user_id = $1
  AND m.status = 'ACTIVE'
  AND r.status = 'ACTIVE'
ORDER BY m.perm_code
`
	queryMenusForUser = `
SELECT DISTINCT m.id, COALESCE(m.parent_id, 0), m.name, m.type, m.perm_code, m.path, m.sort_order, m.status, m.created_at
FROM menus m
JOIN role_menus rm ON rm.menu_id = m.id
JOIN user_roles ur ON ur.role_id = rm.role_id
JOIN roles r ON r.id = ur.role_id
WHERE ur.user_id = $1
  AND m.type = 'MENU'
  AND m.status = 'ACTIVE'
  AND r.status = 'ACTIVE'
ORDER BY m.sort_order, m.id
`
)

// PGXStore 是基于 pgxpool 的认证与 RBAC 持久化实现。
type PGXStore struct {
	pool *pgxpool.Pool
}

// NewStore 创建基于 pgx 连接池的持久化存储。
func NewStore(pool *pgxpool.Pool) *PGXStore {
	return &PGXStore{pool: pool}
}

// EnsureInitialAdmin 幂等创建初始超级管理员账号并绑定 super_admin 角色。
// 返回 true 表示本次新建了账号；账号已存在时不修改其密码与角色。
func (s *PGXStore) EnsureInitialAdmin(ctx context.Context, username, password string) (bool, error) {
	if username == "" || password == "" {
		return false, errors.New("auth: 初始管理员用户名与密码不能为空")
	}
	passwordHash, err := HashPassword(password)
	if err != nil {
		return false, err
	}

	created := false
	txErr := s.withTx(ctx, func(tx pgx.Tx) error {
		if _, roleErr := tx.Exec(ctx, `
INSERT INTO roles (code, name, description, status)
VALUES ('super_admin', '超级管理员', '拥有系统全部菜单与按钮权限', 'ACTIVE')
ON CONFLICT (code) DO NOTHING
`); roleErr != nil {
			return fmt.Errorf("auth: 确保 super_admin 角色存在失败: %w", roleErr)
		}

		var existingID int64
		lookupErr := tx.QueryRow(ctx, `SELECT id FROM users WHERE username = $1`, username).Scan(&existingID)
		if lookupErr == nil {
			return nil
		}
		if !errors.Is(lookupErr, pgx.ErrNoRows) {
			return fmt.Errorf("auth: 查询初始管理员失败: %w", lookupErr)
		}

		var userID int64
		if createErr := tx.QueryRow(ctx, `
INSERT INTO users (username, password_hash, display_name, status)
VALUES ($1, $2, $3, 'ACTIVE')
RETURNING id
`, username, passwordHash, "超级管理员").Scan(&userID); createErr != nil {
			return mapPGError("auth: 创建初始管理员失败", createErr)
		}

		if _, bindErr := tx.Exec(ctx, `
INSERT INTO user_roles (user_id, role_id)
SELECT $1, id FROM roles WHERE code = 'super_admin'
ON CONFLICT (user_id, role_id) DO NOTHING
`, userID); bindErr != nil {
			return fmt.Errorf("auth: 绑定初始管理员角色失败: %w", bindErr)
		}

		detail, detailErr := json.Marshal(map[string]any{"username": username})
		if detailErr != nil {
			return fmt.Errorf("auth: 序列化初始管理员审计详情失败: %w", detailErr)
		}
		if _, auditErr := tx.Exec(ctx, `
INSERT INTO audit_logs (actor_username, action, target_type, target_id, detail, trace_id)
VALUES ('system', 'user.ensure_initial_admin', 'user', $1, $2, $3)
`, strconv.FormatInt(userID, 10), string(detail), observability.TraceIDFromContext(ctx)); auditErr != nil {
			return fmt.Errorf("auth: 写入初始管理员审计日志失败: %w", auditErr)
		}

		created = true
		return nil
	})
	if txErr != nil {
		return false, txErr
	}
	return created, nil
}

// CreateUser 在事务内创建用户并绑定角色。
func (s *PGXStore) CreateUser(ctx context.Context, username, displayName, passwordHash string, roleIDs []int64) (User, error) {
	var user User
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
INSERT INTO users (username, password_hash, display_name, status)
VALUES ($1, $2, $3, 'ACTIVE')
RETURNING id, username, display_name, status, created_at
`, username, passwordHash, displayName).Scan(
			&user.ID, &user.Username, &user.DisplayName, &user.Status, &user.CreatedAt,
		); err != nil {
			return mapPGError("auth: 创建用户失败", err)
		}

		if len(roleIDs) > 0 {
			if _, err := tx.Exec(ctx, `
INSERT INTO user_roles (user_id, role_id)
SELECT $1, unnest($2::bigint[])
ON CONFLICT (user_id, role_id) DO NOTHING
`, user.ID, roleIDs); err != nil {
				return mapPGError("auth: 绑定用户角色失败", err)
			}
		}

		roles, err := listRolesByUserID(ctx, tx, user.ID)
		if err != nil {
			return err
		}
		user.Roles = roles
		return nil
	})
	if err != nil {
		return User{}, err
	}
	return user, nil
}

// ListUsers 查询全部用户及其已绑定角色。
func (s *PGXStore) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id, username, display_name, status, created_at
FROM users
ORDER BY id
`)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询用户列表失败: %w", err)
	}
	defer rows.Close()

	users := make([]User, 0)
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Username, &u.DisplayName, &u.Status, &u.CreatedAt); err != nil {
			return nil, fmt.Errorf("auth: 扫描用户记录失败: %w", err)
		}
		users = append(users, u)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历用户列表失败: %w", err)
	}

	for i := range users {
		roles, err := listRolesByUserID(ctx, s.pool, users[i].ID)
		if err != nil {
			return nil, err
		}
		users[i].Roles = roles
	}
	return users, nil
}

// AssignRoles 覆盖式设置指定用户的角色集合。
func (s *PGXStore) AssignRoles(ctx context.Context, userID int64, roleIDs []int64) error {
	return s.withTx(ctx, func(tx pgx.Tx) error {
		if err := ensureUserExists(ctx, tx, userID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM user_roles WHERE user_id = $1`, userID); err != nil {
			return fmt.Errorf("auth: 清理用户角色失败: %w", err)
		}
		if len(roleIDs) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO user_roles (user_id, role_id)
SELECT $1, unnest($2::bigint[])
ON CONFLICT (user_id, role_id) DO NOTHING
`, userID, roleIDs); err != nil {
			return mapPGError("auth: 写入用户角色失败", err)
		}
		return nil
	})
}

// CreateRole 创建角色并返回持久化结果。
func (s *PGXStore) CreateRole(ctx context.Context, code, name, description string) (Role, error) {
	var role Role
	err := s.pool.QueryRow(ctx, `
INSERT INTO roles (code, name, description, status)
VALUES ($1, $2, $3, 'ACTIVE')
RETURNING id, code, name, description, status, created_at
`, code, name, description).Scan(
		&role.ID, &role.Code, &role.Name, &role.Description, &role.Status, &role.CreatedAt,
	)
	if err != nil {
		return Role{}, mapPGError("auth: 创建角色失败", err)
	}
	role.MenuIDs = []int64{}
	return role, nil
}

// ListRoles 查询全部角色及其已绑定菜单/按钮 ID。
func (s *PGXStore) ListRoles(ctx context.Context) ([]Role, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id, code, name, description, status, created_at
FROM roles
ORDER BY id
`)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询角色列表失败: %w", err)
	}
	defer rows.Close()

	roles := make([]Role, 0)
	for rows.Next() {
		var r Role
		if err := rows.Scan(&r.ID, &r.Code, &r.Name, &r.Description, &r.Status, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("auth: 扫描角色记录失败: %w", err)
		}
		r.MenuIDs = []int64{}
		roles = append(roles, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历角色列表失败: %w", err)
	}

	for i := range roles {
		ids, err := listMenuIDsByRoleID(ctx, s.pool, roles[i].ID)
		if err != nil {
			return nil, err
		}
		roles[i].MenuIDs = ids
	}
	return roles, nil
}

// AssignMenus 覆盖式设置指定角色绑定的菜单与按钮权限集合。
func (s *PGXStore) AssignMenus(ctx context.Context, roleID int64, menuIDs []int64) error {
	return s.withTx(ctx, func(tx pgx.Tx) error {
		if err := ensureRoleExists(ctx, tx, roleID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM role_menus WHERE role_id = $1`, roleID); err != nil {
			return fmt.Errorf("auth: 清理角色权限失败: %w", err)
		}
		if len(menuIDs) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO role_menus (role_id, menu_id)
SELECT $1, unnest($2::bigint[])
ON CONFLICT (role_id, menu_id) DO NOTHING
`, roleID, menuIDs); err != nil {
			return mapPGError("auth: 写入角色权限失败", err)
		}
		return nil
	})
}

// CreateMenu 创建菜单或按钮权限节点。
func (s *PGXStore) CreateMenu(ctx context.Context, input MenuInput) (Menu, error) {
	var menu Menu
	var parentID int64
	var parentArg any
	if input.ParentID != nil {
		parentArg = *input.ParentID
	}
	err := s.pool.QueryRow(ctx, `
INSERT INTO menus (parent_id, name, type, perm_code, path, sort_order, status)
VALUES ($1, $2, $3, $4, $5, $6, 'ACTIVE')
RETURNING id, COALESCE(parent_id, 0), name, type, perm_code, path, sort_order, status, created_at
`, parentArg, input.Name, input.Type, input.PermCode, input.Path, input.SortOrder).Scan(
		&menu.ID,
		&parentID,
		&menu.Name,
		&menu.Type,
		&menu.PermCode,
		&menu.Path,
		&menu.SortOrder,
		&menu.Status,
		&menu.CreatedAt,
	)
	if err != nil {
		return Menu{}, mapPGError("auth: 创建菜单权限失败", err)
	}
	if parentID > 0 {
		menu.ParentID = &parentID
	}
	menu.Children = []Menu{}
	return menu, nil
}

// ListMenus 按排序号查询全部菜单与按钮权限节点（扁平列表）。
func (s *PGXStore) ListMenus(ctx context.Context) ([]Menu, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id, COALESCE(parent_id, 0), name, type, perm_code, path, sort_order, status, created_at
FROM menus
ORDER BY sort_order, id
`)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询菜单列表失败: %w", err)
	}
	defer rows.Close()

	menus := make([]Menu, 0)
	for rows.Next() {
		var menu Menu
		var parentID int64
		if err := rows.Scan(
			&menu.ID,
			&parentID,
			&menu.Name,
			&menu.Type,
			&menu.PermCode,
			&menu.Path,
			&menu.SortOrder,
			&menu.Status,
			&menu.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("auth: 扫描菜单记录失败: %w", err)
		}
		if parentID > 0 {
			menu.ParentID = &parentID
		}
		menu.Children = []Menu{}
		menus = append(menus, menu)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历菜单列表失败: %w", err)
	}
	return menus, nil
}

// CredentialsByUsername 按用户名查询登录凭证；不存在时返回 ErrNotFound。
func (s *PGXStore) CredentialsByUsername(ctx context.Context, username string) (Credentials, error) {
	var creds Credentials
	err := s.pool.QueryRow(ctx, queryUserAuthByUsername, username).Scan(
		&creds.UserID, &creds.Username, &creds.DisplayName, &creds.PasswordHash, &creds.Status,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Credentials{}, ErrNotFound
		}
		return Credentials{}, fmt.Errorf("auth: 查询用户凭证失败: %w", err)
	}
	return creds, nil
}

// CreateSession 持久化会话记录，仅保存 Token 的 SHA-256 哈希与 CSRF Token。
func (s *PGXStore) CreateSession(ctx context.Context, userID int64, tokenHash, csrfToken string, expiresAt time.Time) error {
	if _, err := s.pool.Exec(ctx, queryInsertSession, userID, tokenHash, csrfToken, expiresAt); err != nil {
		return fmt.Errorf("auth: 创建会话失败: %w", err)
	}
	return nil
}

// GetSessionByTokenHash 按 Token 哈希查询有效会话及所属用户；不存在时返回 ErrNotFound。
func (s *PGXStore) GetSessionByTokenHash(ctx context.Context, tokenHash string) (Session, error) {
	var sess Session
	err := s.pool.QueryRow(ctx, querySessionByHash, tokenHash).Scan(
		&sess.User.ID,
		&sess.User.Username,
		&sess.User.DisplayName,
		&sess.User.Status,
		&sess.CSRFToken,
		&sess.ExpiresAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Session{}, ErrNotFound
		}
		return Session{}, fmt.Errorf("auth: 查询会话失败: %w", err)
	}
	return sess, nil
}

// DeleteSessionByTokenHash 删除指定 Token 哈希对应的会话。
func (s *PGXStore) DeleteSessionByTokenHash(ctx context.Context, tokenHash string) error {
	if _, err := s.pool.Exec(ctx, queryDeleteSession, tokenHash); err != nil {
		return fmt.Errorf("auth: 删除会话失败: %w", err)
	}
	return nil
}

// PermissionsForUser 查询用户通过启用角色绑定的全部权限码（同时覆盖菜单与按钮）。
func (s *PGXStore) PermissionsForUser(ctx context.Context, userID int64) ([]string, error) {
	rows, err := s.pool.Query(ctx, queryPermissions, userID)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询用户权限失败: %w", err)
	}
	defer rows.Close()

	perms := make([]string, 0)
	for rows.Next() {
		var code string
		if err := rows.Scan(&code); err != nil {
			return nil, fmt.Errorf("auth: 扫描用户权限失败: %w", err)
		}
		perms = append(perms, code)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历用户权限失败: %w", err)
	}
	return perms, nil
}

// MenusForUser 查询用户可见的 MENU 类型节点（不含按钮），用于渲染侧边栏导航。
func (s *PGXStore) MenusForUser(ctx context.Context, userID int64) ([]Menu, error) {
	rows, err := s.pool.Query(ctx, queryMenusForUser, userID)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询用户菜单失败: %w", err)
	}
	defer rows.Close()

	menus := make([]Menu, 0)
	for rows.Next() {
		var menu Menu
		var parentID int64
		if err := rows.Scan(
			&menu.ID,
			&parentID,
			&menu.Name,
			&menu.Type,
			&menu.PermCode,
			&menu.Path,
			&menu.SortOrder,
			&menu.Status,
			&menu.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("auth: 扫描用户菜单失败: %w", err)
		}
		if parentID > 0 {
			menu.ParentID = &parentID
		}
		menu.Children = []Menu{}
		menus = append(menus, menu)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历用户菜单失败: %w", err)
	}
	return menus, nil
}

type pgxQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (s *PGXStore) withTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("auth: 开启事务失败: %w", err)
	}
	defer func() {
		if rerr := tx.Rollback(ctx); rerr != nil && !errors.Is(rerr, pgx.ErrTxClosed) {
			slog.Default().WarnContext(ctx, "回滚认证管理事务失败", slog.String("error", rerr.Error()))
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("auth: 提交事务失败: %w", err)
	}
	return nil
}

func ensureUserExists(ctx context.Context, tx pgx.Tx, id int64) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM users WHERE id = $1)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("auth: 校验用户是否存在失败: %w", err)
	}
	if !exists {
		return ErrNotFound
	}
	return nil
}

func ensureRoleExists(ctx context.Context, tx pgx.Tx, id int64) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM roles WHERE id = $1)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("auth: 校验角色是否存在失败: %w", err)
	}
	if !exists {
		return ErrNotFound
	}
	return nil
}

func listRolesByUserID(ctx context.Context, q pgxQuerier, userID int64) ([]Role, error) {
	rows, err := q.Query(ctx, `
SELECT r.id, r.code, r.name, r.description, r.status, r.created_at
FROM roles r
JOIN user_roles ur ON ur.role_id = r.id
WHERE ur.user_id = $1
ORDER BY r.id
`, userID)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询用户角色失败: %w", err)
	}
	defer rows.Close()

	roles := make([]Role, 0)
	for rows.Next() {
		var r Role
		if err := rows.Scan(&r.ID, &r.Code, &r.Name, &r.Description, &r.Status, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("auth: 扫描用户角色失败: %w", err)
		}
		r.MenuIDs = []int64{}
		roles = append(roles, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历用户角色失败: %w", err)
	}
	return roles, nil
}

func listMenuIDsByRoleID(ctx context.Context, q pgxQuerier, roleID int64) ([]int64, error) {
	rows, err := q.Query(ctx, `SELECT menu_id FROM role_menus WHERE role_id = $1 ORDER BY menu_id`, roleID)
	if err != nil {
		return nil, fmt.Errorf("auth: 查询角色权限失败: %w", err)
	}
	defer rows.Close()

	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("auth: 扫描角色权限失败: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("auth: 遍历角色权限失败: %w", err)
	}
	return ids, nil
}

func mapPGError(prefix string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return fmt.Errorf("%s: %w", prefix, ErrConflict)
	}
	if errors.Is(err, ErrNotFound) {
		return err
	}
	return fmt.Errorf("%s: %w", prefix, err)
}
