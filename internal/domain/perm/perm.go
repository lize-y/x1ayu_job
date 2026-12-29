// Package perm 统一定义管理台 RBAC 权限码常量与静态权限目录（Code as Source of Truth）。
// 所有路由鉴权、按钮显隐与角色权限分配均以本包为准，不再维护数据库菜单表。
package perm

// 系统管理与审计相关权限码。
const (
	// SystemManage 系统管理分组管理权限码（兼容旧角色配置）。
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
	// RoleWrite 角色创建与权限分配权限码。
	RoleWrite = "role:write"
)

// 调度中心与接入点相关权限码。
const (
	// SchedulerManage 调度中心分组管理权限码（兼容旧角色配置）。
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

// Item 描述单个可分配权限点的元数据，用于角色管理页渲染权限勾选清单。
type Item struct {
	Code        string `json:"code"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

// Group 表示一组按业务模块划分的权限清单。
type Group struct {
	Key   string `json:"key"`
	Name  string `json:"name"`
	Items []Item `json:"items"`
}

var staticCatalog = []Group{
	{
		Key:  "scheduler",
		Name: "调度中心",
		Items: []Item{
			{Code: EndpointRead, Name: "查看接入点", Description: "查看业务网关接入点列表与状态"},
			{Code: EndpointWrite, Name: "编辑接入点", Description: "创建、编辑接入点及执行双 Key 密钥轮换"},
			{Code: JobRead, Name: "查看任务定义", Description: "查看定时与手动任务定义列表"},
			{Code: JobWrite, Name: "编辑任务定义", Description: "创建、编辑任务定义与启停状态"},
			{Code: JobTrigger, Name: "手动触发任务", Description: "立即手动触发单次任务执行"},
			{Code: RunRead, Name: "查看执行记录", Description: "查看任务执行实例与投递明细"},
			{Code: RunReplay, Name: "死信重放", Description: "对 DEAD 终态执行记录发起单条或批量重放"},
		},
	},
	{
		Key:  "system",
		Name: "系统管理",
		Items: []Item{
			{Code: UserRead, Name: "查看用户", Description: "查看管理台用户列表与角色绑定"},
			{Code: UserWrite, Name: "管理用户", Description: "创建用户与分配角色"},
			{Code: RoleRead, Name: "查看角色", Description: "查看角色列表及已分配权限"},
			{Code: RoleWrite, Name: "管理角色", Description: "创建角色并分配权限码"},
			{Code: AlertRead, Name: "查看告警配置", Description: "查看全局告警策略与聚合退避参数"},
			{Code: AlertWrite, Name: "编辑告警配置", Description: "修改告警策略并发送测试告警"},
			{Code: SecurityRead, Name: "查看安全配置", Description: "查看管理台与 /metrics IP 白名单配置"},
			{Code: SecurityWrite, Name: "编辑安全配置", Description: "修改管理台与 /metrics IP 白名单配置"},
			{Code: AuditRead, Name: "查看审计日志", Description: "查看系统高危操作审计记录"},
		},
	},
}

var validCodeSet = buildValidCodeSet()

func buildValidCodeSet() map[string]struct{} {
	set := map[string]struct{}{
		SystemManage:    {},
		SchedulerManage: {},
	}
	for _, g := range staticCatalog {
		for _, item := range g.Items {
			set[item.Code] = struct{}{}
		}
	}
	return set
}

// Catalog 返回按模块分组的静态权限目录副本，供角色权限分配页展示。
func Catalog() []Group {
	out := make([]Group, len(staticCatalog))
	for i, g := range staticCatalog {
		items := make([]Item, len(g.Items))
		copy(items, g.Items)
		out[i] = Group{
			Key:   g.Key,
			Name:  g.Name,
			Items: items,
		}
	}
	return out
}

// AllCodes 返回系统内全部有效权限码（含分组管理码，供 super_admin 角色自动拥有全量权限）。
func AllCodes() []string {
	out := make([]string, 0, len(validCodeSet))
	out = append(out, SchedulerManage, SystemManage)
	for _, g := range staticCatalog {
		for _, item := range g.Items {
			out = append(out, item.Code)
		}
	}
	return out
}

// IsValid 判断给定权限码是否为系统静态声明的合法权限码。
func IsValid(code string) bool {
	_, ok := validCodeSet[code]
	return ok
}
