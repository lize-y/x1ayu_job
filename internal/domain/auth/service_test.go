package auth

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type fakeUserStore struct {
	createdUsername     string
	createdDisplayName  string
	createdPasswordHash string
	createdRoleIDs      []int64
	createCalls         int
	createErr           error
	createResult        User

	users      []User
	listErr    error
	assignErr  error
	assignUser int64
	assignIDs  []int64
	assignCall int
}

func (f *fakeUserStore) CreateUser(_ context.Context, username, displayName, passwordHash string, roleIDs []int64) (User, error) {
	f.createCalls++
	if f.createErr != nil {
		return User{}, f.createErr
	}
	f.createdUsername = username
	f.createdDisplayName = displayName
	f.createdPasswordHash = passwordHash
	f.createdRoleIDs = roleIDs
	return f.createResult, nil
}

func (f *fakeUserStore) ListUsers(_ context.Context) ([]User, error) {
	return f.users, f.listErr
}

func (f *fakeUserStore) AssignRoles(_ context.Context, userID int64, roleIDs []int64) error {
	f.assignCall++
	if f.assignErr != nil {
		return f.assignErr
	}
	f.assignUser = userID
	f.assignIDs = roleIDs
	return nil
}

type fakeRoleStore struct {
	createdCode        string
	createdName        string
	createdDescription string
	createCalls        int
	createErr          error
	createResult       Role

	roles      []Role
	listErr    error
	assignErr  error
	assignRole int64
	assignIDs  []int64
	assignCall int
}

func (f *fakeRoleStore) CreateRole(_ context.Context, code, name, description string) (Role, error) {
	f.createCalls++
	if f.createErr != nil {
		return Role{}, f.createErr
	}
	f.createdCode = code
	f.createdName = name
	f.createdDescription = description
	return f.createResult, nil
}

func (f *fakeRoleStore) ListRoles(_ context.Context) ([]Role, error) {
	return f.roles, f.listErr
}

func (f *fakeRoleStore) AssignMenus(_ context.Context, roleID int64, menuIDs []int64) error {
	f.assignCall++
	if f.assignErr != nil {
		return f.assignErr
	}
	f.assignRole = roleID
	f.assignIDs = menuIDs
	return nil
}

type fakeMenuStore struct {
	input        MenuInput
	createCalls  int
	createErr    error
	createResult Menu

	menus   []Menu
	listErr error
}

func (f *fakeMenuStore) CreateMenu(_ context.Context, input MenuInput) (Menu, error) {
	f.createCalls++
	if f.createErr != nil {
		return Menu{}, f.createErr
	}
	f.input = input
	return f.createResult, nil
}

func (f *fakeMenuStore) ListMenus(_ context.Context) ([]Menu, error) {
	return f.menus, f.listErr
}

func TestUserServiceCreateUserWritesAudit(t *testing.T) {
	t.Parallel()

	store := &fakeUserStore{createResult: User{ID: 11, Username: "alice", DisplayName: "Alice"}}
	recorder := &fakeAuditRecorder{}
	svc := NewUserService(store, recorder)
	actor := Actor{UserID: 1, Username: "admin", TraceID: "trace-create-user"}

	user, err := svc.CreateUser(context.Background(), actor, CreateUserInput{
		Username:    "alice",
		DisplayName: "",
		Password:    "top-secret-pass",
		RoleIDs:     []int64{2, 3},
	})
	if err != nil {
		t.Fatalf("CreateUser 返回错误: %v", err)
	}
	if user.ID != 11 {
		t.Fatalf("返回用户 ID = %d，期望 11", user.ID)
	}
	if store.createdUsername != "alice" || store.createdDisplayName != "alice" {
		t.Fatalf("用户名或默认显示名异常: %q %q", store.createdUsername, store.createdDisplayName)
	}
	if store.createdPasswordHash == "top-secret-pass" || !VerifyPassword(store.createdPasswordHash, "top-secret-pass") {
		t.Fatal("传入存储层的密码必须经过 bcrypt 哈希")
	}
	if len(store.createdRoleIDs) != 2 || store.createdRoleIDs[0] != 2 || store.createdRoleIDs[1] != 3 {
		t.Fatalf("角色 ID = %v，期望 [2 3]", store.createdRoleIDs)
	}

	if len(recorder.entries) != 1 {
		t.Fatalf("应写入 1 条审计，实际 %d 条", len(recorder.entries))
	}
	entry := recorder.entries[0]
	if entry.Action != "user.create" || entry.TargetType != "user" || entry.TargetID != "11" {
		t.Fatalf("审计内容异常: %+v", entry)
	}
	if entry.ActorUserID != 1 || entry.ActorUsername != "admin" || entry.TraceID != "trace-create-user" {
		t.Fatalf("审计操作者或 TraceID 异常: %+v", entry)
	}
	if _, exists := entry.Detail["password"]; exists {
		t.Fatal("审计详情不得包含密码字段")
	}
	raw, err := json.Marshal(entry.Detail)
	if err != nil {
		t.Fatalf("序列化审计详情失败: %v", err)
	}
	if strings.Contains(string(raw), "top-secret-pass") || strings.Contains(string(raw), store.createdPasswordHash) {
		t.Fatal("审计详情不得包含明文密码或密码哈希")
	}
}

func TestUserServiceCreateUserValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input CreateUserInput
	}{
		{name: "空用户名", input: CreateUserInput{Username: "  ", Password: "valid-pass-123"}},
		{name: "密码过短", input: CreateUserInput{Username: "alice", Password: "short"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeUserStore{}
			recorder := &fakeAuditRecorder{}
			svc := NewUserService(store, recorder)
			if _, err := svc.CreateUser(context.Background(), Actor{UserID: 1}, tc.input); err == nil {
				t.Fatal("非法输入应返回错误")
			}
			if store.createCalls != 0 {
				t.Fatal("校验失败时不应调用存储层")
			}
			if len(recorder.entries) != 0 {
				t.Fatal("校验失败时不应写入审计日志")
			}
		})
	}
}

func TestUserServiceAssignRolesWritesAudit(t *testing.T) {
	t.Parallel()

	store := &fakeUserStore{}
	recorder := &fakeAuditRecorder{}
	svc := NewUserService(store, recorder)

	err := svc.AssignRoles(context.Background(), Actor{UserID: 1, Username: "admin"}, 22, []int64{4, 5})
	if err != nil {
		t.Fatalf("AssignRoles 返回错误: %v", err)
	}
	if store.assignUser != 22 || len(store.assignIDs) != 2 {
		t.Fatalf("分配角色入参异常: user=%d roles=%v", store.assignUser, store.assignIDs)
	}
	if len(recorder.entries) != 1 || recorder.entries[0].Action != "user.assign_roles" || recorder.entries[0].TargetID != "22" {
		t.Fatalf("审计内容异常: %+v", recorder.entries)
	}
}

func TestUserServiceAuditFailureReturnsError(t *testing.T) {
	t.Parallel()

	store := &fakeUserStore{createResult: User{ID: 1, Username: "alice"}}
	recorder := &fakeAuditRecorder{err: errors.New("审计写入失败")}
	svc := NewUserService(store, recorder)

	_, err := svc.CreateUser(context.Background(), Actor{UserID: 1}, CreateUserInput{
		Username: "alice",
		Password: "valid-pass-123",
	})
	if err == nil {
		t.Fatal("审计写入失败时应返回错误")
	}
}

func TestRoleServiceCreateAndAssignMenusWriteAudit(t *testing.T) {
	t.Parallel()

	store := &fakeRoleStore{createResult: Role{ID: 8, Code: "operator", Name: "运维"}}
	recorder := &fakeAuditRecorder{}
	svc := NewRoleService(store, recorder)
	actor := Actor{UserID: 1, Username: "admin"}

	role, err := svc.CreateRole(context.Background(), actor, RoleInput{
		Code:        " operator ",
		Name:        " 运维 ",
		Description: "演示角色",
	})
	if err != nil {
		t.Fatalf("CreateRole 返回错误: %v", err)
	}
	if role.ID != 8 || store.createdCode != "operator" || store.createdName != "运维" {
		t.Fatalf("角色创建入参未规范化: %+v", store)
	}

	if err := svc.AssignMenus(context.Background(), actor, 8, []int64{1, 2, 3}); err != nil {
		t.Fatalf("AssignMenus 返回错误: %v", err)
	}
	if store.assignRole != 8 || len(store.assignIDs) != 3 {
		t.Fatalf("角色权限绑定入参异常: role=%d menus=%v", store.assignRole, store.assignIDs)
	}

	if len(recorder.entries) != 2 {
		t.Fatalf("应写入 2 条审计，实际 %d 条", len(recorder.entries))
	}
	if recorder.entries[0].Action != "role.create" || recorder.entries[0].TargetID != "8" {
		t.Fatalf("角色创建审计异常: %+v", recorder.entries[0])
	}
	if recorder.entries[1].Action != "role.assign_menus" || recorder.entries[1].TargetID != "8" {
		t.Fatalf("角色授权审计异常: %+v", recorder.entries[1])
	}
}

func TestRoleServiceCreateRoleValidation(t *testing.T) {
	t.Parallel()

	store := &fakeRoleStore{}
	svc := NewRoleService(store, &fakeAuditRecorder{})
	if _, err := svc.CreateRole(context.Background(), Actor{}, RoleInput{Code: "", Name: "空编码"}); err == nil {
		t.Fatal("空角色编码应返回错误")
	}
	if store.createCalls != 0 {
		t.Fatal("校验失败时不应调用存储层")
	}
}

func TestMenuServiceCreateMenuWritesAudit(t *testing.T) {
	t.Parallel()

	store := &fakeMenuStore{createResult: Menu{ID: 15, Name: "报表", Type: MenuTypeMenu, PermCode: "report:read", Path: "/reports"}}
	recorder := &fakeAuditRecorder{}
	svc := NewMenuService(store, recorder)

	menu, err := svc.CreateMenu(context.Background(), Actor{UserID: 1, Username: "admin"}, MenuInput{
		Name:      " 报表 ",
		Type:      MenuTypeMenu,
		PermCode:  " report:read ",
		Path:      " /reports ",
		SortOrder: 5,
	})
	if err != nil {
		t.Fatalf("CreateMenu 返回错误: %v", err)
	}
	if menu.ID != 15 || store.input.Name != "报表" || store.input.PermCode != "report:read" || store.input.Path != "/reports" {
		t.Fatalf("菜单创建入参异常: %+v", store.input)
	}
	if len(recorder.entries) != 1 || recorder.entries[0].Action != "menu.create" || recorder.entries[0].TargetID != "15" {
		t.Fatalf("菜单创建审计异常: %+v", recorder.entries)
	}
}

func TestMenuServiceCreateMenuValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input MenuInput
	}{
		{name: "空名称", input: MenuInput{Name: " ", Type: MenuTypeMenu, PermCode: "x:read", Path: "/x"}},
		{name: "空权限码", input: MenuInput{Name: "X", Type: MenuTypeMenu, PermCode: "", Path: "/x"}},
		{name: "非法类型", input: MenuInput{Name: "X", Type: "LINK", PermCode: "x:read", Path: "/x"}},
		{name: "菜单缺少路径", input: MenuInput{Name: "X", Type: MenuTypeMenu, PermCode: "x:read", Path: ""}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeMenuStore{}
			recorder := &fakeAuditRecorder{}
			svc := NewMenuService(store, recorder)
			if _, err := svc.CreateMenu(context.Background(), Actor{UserID: 1}, tc.input); err == nil {
				t.Fatal("非法菜单输入应返回错误")
			}
			if store.createCalls != 0 || len(recorder.entries) != 0 {
				t.Fatal("校验失败时不应写入存储或审计")
			}
		})
	}
}

func TestMenuServiceListTree(t *testing.T) {
	t.Parallel()

	parentID := int64(1)
	store := &fakeMenuStore{menus: []Menu{
		{ID: 1, Name: "系统管理", Type: MenuTypeMenu, PermCode: "system:manage", Path: "/"},
		{ID: 2, ParentID: &parentID, Name: "用户管理", Type: MenuTypeMenu, PermCode: "user:read", Path: "/users"},
		{ID: 3, ParentID: &parentID, Name: "角色管理", Type: MenuTypeMenu, PermCode: "role:read", Path: "/roles"},
	}}
	svc := NewMenuService(store, &fakeAuditRecorder{})

	tree, err := svc.ListTree(context.Background())
	if err != nil {
		t.Fatalf("ListTree 返回错误: %v", err)
	}
	if len(tree) != 1 || tree[0].ID != 1 {
		t.Fatalf("树形根节点异常: %+v", tree)
	}
	if len(tree[0].Children) != 2 || tree[0].Children[0].ID != 2 || tree[0].Children[1].ID != 3 {
		t.Fatalf("树形子节点异常: %+v", tree[0].Children)
	}
}
