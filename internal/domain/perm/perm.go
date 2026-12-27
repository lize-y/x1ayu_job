// Package perm 统一定义管理台 RBAC 菜单与按钮权限码常量。
// 这里的取值必须与 migrations/00001_init_rbac.sql 和 00002_init_scheduler_tables.sql
// 中预置的 menus.perm_code 完全一致，禁止在业务代码中硬编码权限码字符串。
package perm

// 系统管理与审计相关权限码。
const (
	// SystemManage 系统管理根菜单权限码。
	SystemManage = "system:manage"
	// AuditRead 审计日志查看权限码。
	AuditRead = "audit:read"
	// AlertRead 告警配置查看权限码，供后续告警迁移预置对齐。
	AlertRead = "alert:read"
	// AlertWrite 告警配置修改权限码，供后续告警迁移预置对齐。
	AlertWrite = "alert:write"
)

// 用户管理相关权限码。
const (
	// UserRead 用户列表查看权限码。
	UserRead = "user:read"
	// UserWrite 用户创建与编辑权限码。
	UserWrite = "user:write"
)

// 角色管理相关权限码。
const (
	// RoleRead 角色列表查看权限码。
	RoleRead = "role:read"
	// RoleWrite 角色创建与编辑权限码。
	RoleWrite = "role:write"
)

// 菜单权限管理相关权限码。
const (
	// MenuRead 菜单列表查看权限码。
	MenuRead = "menu:read"
	// MenuWrite 菜单创建与编辑权限码。
	MenuWrite = "menu:write"
)

// 调度中心与接入点相关权限码。
const (
	// SchedulerManage 调度中心根菜单权限码。
	SchedulerManage = "scheduler:manage"
	// EndpointRead 接入点查看权限码。
	EndpointRead = "endpoint:read"
	// EndpointWrite 接入点创建与编辑权限码。
	EndpointWrite = "endpoint:write"
)

// 任务定义相关权限码。
const (
	// JobRead 任务定义查看权限码。
	JobRead = "job:read"
	// JobWrite 任务定义创建与编辑权限码。
	JobWrite = "job:write"
	// JobTrigger 任务手动触发权限码。
	JobTrigger = "job:trigger"
)

// 执行记录相关权限码。
const (
	// RunRead 执行记录查看权限码。
	RunRead = "run:read"
	// RunReplay 死信重放权限码。
	RunReplay = "run:replay"
)
