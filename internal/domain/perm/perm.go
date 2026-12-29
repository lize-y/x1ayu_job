// Package perm 统一定义管理台 RBAC 菜单与按钮权限码常量。
// 这里的取值必须与 migrations/ 下预置的 menus.perm_code 完全一致，禁止在业务代码中硬编码权限码字符串。
package perm

// 系统管理与审计相关权限码。
const (
	// SystemManage 系统管理根菜单权限码。
	SystemManage = "system:manage"
	// AuditRead 审计日志查看权限码。
	AuditRead = "audit:read"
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

// 告警配置相关权限码。
const (
	// AlertRead 全局告警配置查看权限码。
	AlertRead = "alert:read"
	// AlertWrite 全局告警配置编辑与测试发送权限码。
	AlertWrite = "alert:write"
)

// 安全配置（IP 白名单）相关权限码。
const (
	// SecurityRead 安全配置与 IP 白名单查看权限码。
	SecurityRead = "security:read"
	// SecurityWrite 安全配置与 IP 白名单编辑权限码。
	SecurityWrite = "security:write"
)
