// Package i18n 提供零第三方依赖的多语言文案解析与 HTTP 语言中间件。
package i18n

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/lize-y/x1ayu_job/internal/platform/apperr"
)

// 支持的语言标识常量。
const (
	// LocaleZhCN 为简体中文语言标识，也是默认语言。
	LocaleZhCN = "zh-CN"
	// LocaleEnUS 为美式英语语言标识。
	LocaleEnUS = "en-US"
	// DefaultLocale 为系统默认语言。
	DefaultLocale = LocaleZhCN
)

// 语言解析来源常量。
const (
	// QueryLangParam 为 URL 查询参数中的语言参数名。
	QueryLangParam = "lang"
	// CookieLocaleName 为记住用户语言偏好的 Cookie 名。
	CookieLocaleName = "x1ayu_lang"
)

// 通用多语言文案键常量，供业务代码安全引用，避免手写魔法字符串。
const (
	KeyCommonAppName      = "common.app_name"
	KeyCommonLogin        = "common.login"
	KeyCommonLogout       = "common.logout"
	KeyCommonSave         = "common.save"
	KeyCommonCancel       = "common.cancel"
	KeyCommonConfirm      = "common.confirm"
	KeyCommonDelete       = "common.delete"
	KeyCommonEdit         = "common.edit"
	KeyCommonCreate       = "common.create"
	KeyCommonSearch       = "common.search"
	KeyCommonReset        = "common.reset"
	KeyCommonRefresh      = "common.refresh"
	KeyCommonBack         = "common.back"
	KeyCommonSubmit       = "common.submit"
	KeyCommonLoading      = "common.loading"
	KeyCommonSuccess      = "common.success"
	KeyCommonFailed       = "common.failed"
	KeyCommonEmpty        = "common.empty"
	KeyCommonUnauthorized = "common.unauthorized"
)

// 管理台页面与导航文案键常量。
const (
	KeyNavMain           = "nav.main"
	KeyNavGroupScheduler = "nav.group.scheduler"
	KeyNavGroupSystem    = "nav.group.system"
	KeyNavDashboard      = "nav.dashboard"
	KeyNavEndpoints      = "nav.endpoints"
	KeyNavJobs           = "nav.jobs"
	KeyNavRuns           = "nav.runs"
	KeyNavUsers          = "nav.users"
	KeyNavRoles          = "nav.roles"
	KeyNavMenus          = "nav.menus"
	KeyNavAlerts         = "nav.alerts"
	KeyNavAudit          = "nav.audit"
	KeySchedulerOnline   = "scheduler.online"
	KeySchedulerStatus   = "scheduler.status"
	KeyThemeToggle       = "theme.toggle"
)

type localeContextKey struct{}

//nolint:gosec // 多语言文案键字典（包含密码/密钥等表单标签文案），不含真实凭据。
var catalogs = map[string]map[string]string{
	LocaleZhCN: {
		KeyCommonAppName:                    "任务调度管理台",
		KeyCommonLogin:                      "登录",
		KeyCommonLogout:                     "退出登录",
		KeyCommonSave:                       "保存",
		KeyCommonCancel:                     "取消",
		KeyCommonConfirm:                    "确认",
		KeyCommonDelete:                     "删除",
		KeyCommonEdit:                       "编辑",
		KeyCommonCreate:                     "新建",
		KeyCommonSearch:                     "搜索",
		KeyCommonReset:                      "重置",
		KeyCommonRefresh:                    "刷新",
		KeyCommonBack:                       "返回",
		KeyCommonSubmit:                     "提交",
		KeyCommonLoading:                    "加载中...",
		KeyCommonSuccess:                    "操作成功",
		KeyCommonFailed:                     "操作失败",
		KeyCommonEmpty:                      "暂无数据",
		KeyCommonUnauthorized:               "请先登录",
		KeyNavMain:                          "主导航",
		KeyNavGroupScheduler:                "调度中心",
		KeyNavGroupSystem:                   "系统管理",
		KeyNavDashboard:                     "概览",
		KeyNavEndpoints:                     "接入点管理",
		KeyNavJobs:                          "任务定义",
		KeyNavRuns:                          "执行记录",
		KeyNavUsers:                         "用户管理",
		KeyNavRoles:                         "角色管理",
		KeyNavMenus:                         "菜单权限",
		KeyNavAlerts:                        "告警配置",
		KeyNavAudit:                         "审计日志",
		KeySchedulerOnline:                  "调度器在线",
		KeySchedulerStatus:                  "调度器运行状态",
		KeyThemeToggle:                      "切换浅色/深色主题",
		"common.close":                      "关闭",
		"common.query":                      "查询",
		"user.menu.theme":                   "外观主题",
		"user.menu.language":                "界面语言",
		"theme.light":                       "浅色",
		"theme.dark":                        "深色",
		"lang.zh":                           "中文",
		"lang.en":                           "EN",
		"login.title":                       "登录 x1ayu_job",
		"login.subtitle":                    "任务调度中心",
		"login.username":                    "用户名",
		"login.password":                    "密码",
		"login.note":                        "仅限授权账号访问，登录与高危操作均记录审计日志。",
		"dashboard.subtitle":                "今日调度统计、最近执行记录与告警动态",
		"dashboard.manual":                  "手动触发",
		"dashboard.kpi":                     "调度统计",
		"dashboard.kpi.endpoints":           "接入点总数",
		"dashboard.kpi.endpoints_active":    "启用",
		"dashboard.kpi.endpoints_sub":       "按项目隔离的网关接入点",
		"dashboard.kpi.jobs":                "启用任务数",
		"dashboard.kpi.jobs_total":          "总数",
		"dashboard.kpi.jobs_sub":            "当前处于 ENABLED 的任务定义",
		"dashboard.kpi.runs":                "执行总数",
		"dashboard.kpi.dead":                "死信队列",
		"dashboard.kpi.dead_replay":         "待重放",
		"dashboard.kpi.dead_sub":            "达到最大重试后进入 DEAD",
		"dashboard.recent":                  "最近执行记录",
		"dashboard.recent_hint":             "按最新更新时间排序",
		"dashboard.recent_empty":            "暂无执行记录",
		"dashboard.perms":                   "当前权限码",
		"dashboard.col.status":              "状态",
		"dashboard.col.job":                 "任务",
		"dashboard.col.endpoint":            "接入点",
		"dashboard.col.result":              "结果",
		"dashboard.col.time":                "时间",
		"endpoints.subtitle":                "按业务项目管理网关接入点与签名密钥",
		"endpoints.register":                "注册接入点",
		"endpoints.register_hint":           "密钥仅提交保存，页面不回显明文",
		"endpoints.create":                  "创建接入点",
		"endpoints.save":                    "保存",
		"endpoints.search_placeholder":      "搜索接入点...",
		"endpoints.col.endpoint":            "接入点",
		"endpoints.col.base_url":            "网关地址",
		"endpoints.col.key":                 "主 Key",
		"endpoints.col.jobs":                "任务数",
		"endpoints.col.status":              "状态",
		"endpoints.col.actions":             "操作",
		"endpoints.action.jobs":             "任务",
		"endpoints.action.key":              "密钥",
		"endpoints.secret_hint":             "密钥仅在提交时保存，后续页面只展示 Key ID 与脱敏配置状态。",
		"endpoints.field.project_id":        "项目标识",
		"endpoints.field.name":              "名称",
		"endpoints.field.base_url":          "网关地址",
		"endpoints.field.active_key_id":     "主 Key ID",
		"endpoints.field.active_secret":     "主 Key Secret",
		"endpoints.field.secondary_key_id":  "备 Key ID（可选）",
		"endpoints.field.secondary_secret":  "备 Key Secret（可选）",
		"endpoints.field.timeout":           "超时 (ms)",
		"endpoints.field.status":            "状态",
		"endpoints.field.alert":             "告警通知",
		"endpoints.field.alert_follow":      "跟随全局",
		"endpoints.field.alert_custom":      "自定义",
		"endpoints.field.alert_off":         "关闭",
		"endpoints.field.webhook":           "Webhook URL",
		"endpoints.field.alert_secret":      "加签 Secret",
		"endpoints.list_title":              "接入点列表",
		"endpoints.list_hint":               "点击「任务」进入该接入点专属的任务列表",
		"endpoints.empty":                   "暂无接入点",
		"endpoints.timeout":                 "超时",
		"endpoints.active_key":              "主 Key ID",
		"endpoints.masked":                  "已配置（脱敏）",
		"endpoints.jobs_unit":               "个任务",
		"endpoints.view_jobs":               "查看任务",
		"endpoints.rotate_key":              "轮换密钥",
		"endpoints.rotate_title":            "轮换密钥 · %s",
		"endpoints.current_key":             "当前主 Key",
		"endpoints.key_active":              "使用中",
		"endpoints.secondary_key_label":     "备 Key（过渡期）",
		"endpoints.clear_secondary":         "清理备 Key",
		"endpoints.new_key_id":              "新 Key ID",
		"endpoints.new_secret":              "新 Secret",
		"endpoints.secret_placeholder":      "输入新密钥",
		"endpoints.rotate_notice":           "轮换期间新旧密钥同时生效，平滑切换不中断业务。",
		"endpoints.rotate_confirm":          "确认轮换",
		"endpoints.disable":                 "停用",
		"endpoints.enable":                  "启用",
		"jobs.subtitle":                     "按接入点管理任务定义与调度策略",
		"jobs.projects":                     "接入点切换",
		"jobs.endpoint_select":              "接入点",
		"jobs.create":                       "新建任务",
		"jobs.create_hint":                  "任务定义默认绑定当前选中的接入点",
		"jobs.search_placeholder":           "搜索任务...",
		"jobs.endpoint_label":               "所属接入点：",
		"jobs.list_title":                   "任务列表",
		"jobs.list_hint":                    "请求路径自动拼接至",
		"jobs.list_hint_all":                "全部接入点的任务定义",
		"jobs.empty":                        "暂无任务定义",
		"jobs.max_retries":                  "最大重试",
		"jobs.times":                        "次",
		"jobs.sync_200":                     "同步 200",
		"jobs.async_202":                    "异步 202",
		"jobs.async_202_callback":           "异步 202（回调）",
		"jobs.trigger":                      "触发",
		"jobs.col.job":                      "任务",
		"jobs.col.schedule":                 "调度周期",
		"jobs.col.mode":                     "模式",
		"jobs.col.enabled":                  "启停",
		"jobs.col.actions":                  "操作",
		"jobs.field.project_id":             "所属接入点",
		"jobs.field.job_key":                "任务标识 (job_key)",
		"jobs.field.name":                   "任务名称",
		"jobs.field.target_path":            "请求路径",
		"jobs.field.http_method":            "方法",
		"jobs.field.schedule_type":          "调度类型",
		"jobs.field.cron_expr":              "Cron 表达式",
		"jobs.field.timezone":               "时区",
		"jobs.field.payload":                "默认 Payload (JSON)",
		"jobs.field.max_retries":            "最大重试",
		"jobs.field.allow_async":            "执行模式",
		"jobs.field.dispatch_ttl":           "投递租约 (s)",
		"jobs.field.accepted_ttl":           "异步租约 (s)",
		"jobs.field.accepted_expire_policy": "回调超时策略",
		"jobs.policy.dead":                  "转入死信并告警（推荐）",
		"jobs.policy.retry":                 "自动重试",
		"jobs.col.policy":                   "回调超时策略",
		"runs.subtitle":                     "按接入点与任务查看执行记录和投递明细",
		"runs.tabs":                         "状态筛选",
		"runs.tab.all":                      "全部",
		"runs.tab.retry":                    "等待重试",
		"runs.tab.accepted":                 "异步运行中",
		"runs.tab.dead":                     "死信队列",
		"runs.project_all":                  "全部",
		"runs.filter_project":               "按接入点筛选",
		"runs.search_placeholder":           "搜索任务或 Run ID...",
		"runs.batch_replay":                 "批量重放",
		"runs.list_title":                   "执行记录",
		"runs.list_hint":                    "实时状态与最近一次投递结果",
		"runs.empty":                        "暂无执行记录",
		"runs.detail":                       "明细",
		"runs.replay":                       "重放",
		"runs.select_col":                   "选择",
		"runs.replay_title":                 "重放失败任务（%d 条）",
		"runs.replay_warning":               "将重新触发以下失败任务，原失败记录会保留用于排查。",
		"runs.replay_confirm":               "确认重放",
		"runs.col.status":                   "状态",
		"runs.col.job":                      "任务",
		"runs.col.endpoint":                 "接入点",
		"runs.col.run_id":                   "Run ID",
		"runs.col.attempt_http":             "尝试 / HTTP",
		"runs.col.actions":                  "操作",
		"runs.attempts_title":               "投递明细",
		"runs.attempts_empty":               "暂无投递明细",
		"runs.trace":                        "Trace",
		"run_detail.title":                  "执行记录明细",
		"run_detail.summary":                "执行汇总",
		"run_detail.parent_run":             "父 Run ID",
		"run_detail.project_id":             "项目标识",
		"run_detail.job_key":                "任务标识",
		"run_detail.idempotency_key":        "幂等键",
		"run_detail.status":                 "状态",
		"run_detail.attempts":               "尝试次数",
		"run_detail.scheduled_at":           "计划时间",
		"run_detail.next_run_at":            "下次运行",
		"run_detail.lease_until":            "租约到期",
		"run_detail.last_http":              "最近 HTTP 状态码",
		"run_detail.last_error":             "最近错误",
		"run_detail.is_replay":              "是否重放",
		"run_detail.no":                     "否",
		"run_detail.trace_id":               "Trace ID",
		"run_detail.finished_at":            "完成时间",
		"run_detail.created_at":             "创建时间",
		"run_detail.updated_at":             "更新时间",
		"run_detail.attempts_title":         "投递明细",
		"run_detail.attempts_hint":          "每次投递结果与耗时",
		"run_detail.attempts_empty":         "暂无投递明细",
		"run_detail.callback_at":            "回调时间",
		"users.subtitle":                    "管理登录账号状态与角色绑定",
		"users.create":                      "新建用户",
		"users.create_hint":                 "初始密码至少 8 位",
		"users.search_placeholder":          "搜索用户...",
		"users.list_title":                  "用户列表",
		"users.list_hint":                   "基于角色控制菜单与操作权限",
		"users.empty":                       "暂无用户",
		"users.created_at":                  "创建于",
		"users.no_roles":                    "未分配",
		"users.assign_roles":                "角色",
		"users.assign_roles_title":          "分配角色 · %s",
		"users.col.username":                "用户名",
		"users.col.display_name":            "姓名",
		"users.col.roles":                   "角色",
		"users.col.status":                  "状态",
		"users.col.last_login":              "最近登录",
		"users.col.actions":                 "操作",
		"users.field.username":              "用户名",
		"users.field.display_name":          "姓名",
		"users.field.password":              "初始密码（至少 8 位）",
		"users.field.roles":                 "分配角色",
		"roles.subtitle":                    "维护角色与菜单按钮权限",
		"roles.create":                      "新建角色",
		"roles.create_hint":                 "角色编码全局唯一",
		"roles.list_title":                  "角色列表",
		"roles.list_hint":                   "角色关联的菜单与按钮权限",
		"roles.empty":                       "暂无角色",
		"roles.configure":                   "配置权限",
		"roles.configure_title":             "配置角色权限 · %s",
		"roles.bound":                       "已绑定",
		"roles.permissions_unit":            "项",
		"roles.menu_tree":                   "菜单与按钮权限树",
		"roles.save_permissions":            "保存权限",
		"roles.col.code":                    "角色编码",
		"roles.col.name":                    "名称",
		"roles.col.permissions":             "权限数",
		"roles.col.status":                  "状态",
		"roles.col.actions":                 "操作",
		"roles.field.code":                  "角色编码",
		"roles.field.name":                  "角色名称",
		"roles.field.description":           "描述",
		"menus.subtitle":                    "管理菜单与按钮权限层级",
		"menus.create":                      "新建菜单/按钮",
		"menus.create_hint":                 "权限码与系统权限一一对应",
		"menus.empty":                       "暂无菜单权限",
		"menus.collapse_all":                "全部折叠",
		"menus.expand_all":                  "全部展开",
		"menus.add_child":                   "+ 子项",
		"menus.field.parent":                "父节点",
		"menus.field.parent_root":           "无（根节点）",
		"menus.field.name":                  "名称",
		"menus.field.type":                  "类型",
		"menus.field.perm_code":             "权限码",
		"menus.field.path":                  "路由路径",
		"menus.field.sort_order":            "排序号",
		"menus.col.tree":                    "菜单 / 按钮层级",
		"menus.col.type":                    "类型",
		"menus.col.perm_code":               "权限码",
		"menus.col.path":                    "路由路径",
		"menus.col.actions":                 "操作",
		"audit.col.time":                    "时间",
		"audit.col.actor":                   "操作人",
		"audit.col.action":                  "动作",
		"audit.col.target":                  "目标对象",
		"audit.col.summary":                 "变更摘要",
		"audit.col.trace_id":                "Trace ID",
		"audit.filter.action":               "动作",
		"audit.filter.all":                  "全部",
		"audit.search_placeholder":          "按操作人或目标搜索...",
		"audit.empty":                       "暂无审计日志",
		"audit.query":                       "查询",
		"alerts.global_dingtalk":            "全局钉钉机器人",
		"alerts.enabled":                    "已启用",
		"alerts.disabled":                   "未启用",
		"alerts.webhook_url":                "Webhook URL",
		"alerts.secret":                     "加签 Secret",
		"alerts.secret_configured":          "已配置（脱敏）",
		"alerts.webhook_placeholder":        "https://oapi.dingtalk.com/robot/send?access_token=...",
		"alerts.events_title":               "触发事件",
		"alerts.event.dead":                 "任务进入死信",
		"alerts.event.dead_desc":            "超过最大重试次数或不可重试错误",
		"alerts.event.timeout":              "任务执行超时",
		"alerts.event.timeout_desc":         "超时未收到响应或回调，已自动回收",
		"alerts.event.endpoint":             "接入点连续失败",
		"alerts.event.endpoint_desc":        "同一接入点连续 5 次投递失败",
		"alerts.test":                       "发送测试",
		"alerts.save":                       "保存配置",
		"alerts.empty":                      "暂未配置全局钉钉告警，当前为默认空态。",
		"alerts.store_unavailable":          "告警配置服务暂不可用",
		"alerts.save_success":               "告警配置已保存",
		"alerts.test_success":               "测试告警已发送",
		"alerts.action_failed":              "告警操作失败，请稍后重试",
		"run.status.PENDING":                "等待调度",
		"run.status.RETRY_WAIT":             "等待重试",
		"run.status.DISPATCHING":            "投递中",
		"run.status.ACCEPTED":               "异步受理",
		"run.status.SUCCEEDED":              "已成功",
		"run.status.DEAD":                   "死信",
		"run.status.CANCELED":               "已取消",
		apperr.MessageKeyInvalidArgument:    "请求参数不合法",
		apperr.MessageKeyUnauthorized:       "未认证或登录已失效",
		apperr.MessageKeyForbidden:          "无权执行该操作",
		apperr.MessageKeyNotFound:           "请求的资源不存在",
		apperr.MessageKeyConflict:           "资源状态冲突",
		apperr.MessageKeyRateLimited:        "请求过于频繁，请稍后重试",
		apperr.MessageKeyInternal:           "服务内部错误，请稍后重试",
	},
	LocaleEnUS: {
		KeyCommonAppName:                    "Job Scheduling Console",
		KeyCommonLogin:                      "Sign in",
		KeyCommonLogout:                     "Sign out",
		KeyCommonSave:                       "Save",
		KeyCommonCancel:                     "Cancel",
		KeyCommonConfirm:                    "Confirm",
		KeyCommonDelete:                     "Delete",
		KeyCommonEdit:                       "Edit",
		KeyCommonCreate:                     "Create",
		KeyCommonSearch:                     "Search",
		KeyCommonReset:                      "Reset",
		KeyCommonRefresh:                    "Refresh",
		KeyCommonBack:                       "Back",
		KeyCommonSubmit:                     "Submit",
		KeyCommonLoading:                    "Loading...",
		KeyCommonSuccess:                    "Success",
		KeyCommonFailed:                     "Operation failed",
		KeyCommonEmpty:                      "No data",
		KeyCommonUnauthorized:               "Please sign in first",
		KeyNavMain:                          "Main navigation",
		KeyNavGroupScheduler:                "Scheduler",
		KeyNavGroupSystem:                   "System",
		KeyNavDashboard:                     "Overview",
		KeyNavEndpoints:                     "Endpoints",
		KeyNavJobs:                          "Jobs",
		KeyNavRuns:                          "Runs",
		KeyNavUsers:                         "Users",
		KeyNavRoles:                         "Roles",
		KeyNavMenus:                         "Menus",
		KeyNavAlerts:                        "Alerts",
		KeyNavAudit:                         "Audit log",
		KeySchedulerOnline:                  "Scheduler online",
		KeySchedulerStatus:                  "Scheduler status",
		KeyThemeToggle:                      "Toggle Light / Dark theme",
		"common.close":                      "Close",
		"common.query":                      "Search",
		"user.menu.theme":                   "Theme",
		"user.menu.language":                "Language",
		"theme.light":                       "Light",
		"theme.dark":                        "Dark",
		"lang.zh":                           "中文",
		"lang.en":                           "EN",
		"login.title":                       "Sign in to x1ayu_job",
		"login.subtitle":                    "Job Scheduling Center",
		"login.username":                    "Username",
		"login.password":                    "Password",
		"login.note":                        "Authorized accounts only. Sign-ins and high-risk operations are audited.",
		"dashboard.subtitle":                "Scheduling stats, recent runs and alerts",
		"dashboard.manual":                  "Trigger",
		"dashboard.kpi":                     "Scheduling stats",
		"dashboard.kpi.endpoints":           "Endpoints",
		"dashboard.kpi.endpoints_active":    "active",
		"dashboard.kpi.endpoints_sub":       "Gateway endpoints isolated by project",
		"dashboard.kpi.jobs":                "Enabled jobs",
		"dashboard.kpi.jobs_total":          "total",
		"dashboard.kpi.jobs_sub":            "Job definitions currently ENABLED",
		"dashboard.kpi.runs":                "Total runs",
		"dashboard.kpi.dead":                "Dead queue",
		"dashboard.kpi.dead_replay":         "to replay",
		"dashboard.kpi.dead_sub":            "Moved to DEAD after max retries",
		"dashboard.recent":                  "Recent runs",
		"dashboard.recent_hint":             "Sorted by latest update",
		"dashboard.recent_empty":            "No runs yet",
		"dashboard.perms":                   "Granted permissions",
		"dashboard.col.status":              "Status",
		"dashboard.col.job":                 "Job",
		"dashboard.col.endpoint":            "Endpoint",
		"dashboard.col.result":              "Result",
		"dashboard.col.time":                "Time",
		"endpoints.subtitle":                "Manage gateway endpoints and signing keys by project",
		"endpoints.register":                "Register endpoint",
		"endpoints.register_hint":           "Secrets are stored on submit and never echoed",
		"endpoints.create":                  "Create endpoint",
		"endpoints.save":                    "Save",
		"endpoints.search_placeholder":      "Search endpoints...",
		"endpoints.col.endpoint":            "Endpoint",
		"endpoints.col.base_url":            "Gateway URL",
		"endpoints.col.key":                 "Active key",
		"endpoints.col.jobs":                "Jobs",
		"endpoints.col.status":              "Status",
		"endpoints.col.actions":             "Actions",
		"endpoints.action.jobs":             "Jobs",
		"endpoints.action.key":              "Keys",
		"endpoints.secret_hint":             "Secrets are only saved on submit; pages only show Key ID and masked status.",
		"endpoints.field.project_id":        "Project ID",
		"endpoints.field.name":              "Name",
		"endpoints.field.base_url":          "Gateway URL",
		"endpoints.field.active_key_id":     "Active Key ID",
		"endpoints.field.active_secret":     "Active Key Secret",
		"endpoints.field.secondary_key_id":  "Secondary Key ID (optional)",
		"endpoints.field.secondary_secret":  "Secondary Key Secret (optional)",
		"endpoints.field.timeout":           "Timeout (ms)",
		"endpoints.field.status":            "Status",
		"endpoints.field.alert":             "Alert policy",
		"endpoints.field.alert_follow":      "Use global",
		"endpoints.field.alert_custom":      "Custom",
		"endpoints.field.alert_off":         "Off",
		"endpoints.field.webhook":           "Webhook URL",
		"endpoints.field.alert_secret":      "Signing Secret",
		"endpoints.list_title":              "Endpoints",
		"endpoints.list_hint":               "Click Jobs to open that endpoint's job list",
		"endpoints.empty":                   "No endpoints yet",
		"endpoints.timeout":                 "timeout",
		"endpoints.active_key":              "Active Key ID",
		"endpoints.masked":                  "Configured (masked)",
		"endpoints.jobs_unit":               "jobs",
		"endpoints.view_jobs":               "View jobs",
		"endpoints.rotate_key":              "Rotate key",
		"endpoints.rotate_title":            "Rotate key · %s",
		"endpoints.current_key":             "Current primary Key",
		"endpoints.key_active":              "In use",
		"endpoints.secondary_key_label":     "Secondary Key (transition)",
		"endpoints.clear_secondary":         "Clear secondary Key",
		"endpoints.new_key_id":              "New Key ID",
		"endpoints.new_secret":              "New Secret",
		"endpoints.secret_placeholder":      "Enter new secret",
		"endpoints.rotate_notice":           "Both keys stay valid during rotation so traffic switches without interruption.",
		"endpoints.rotate_confirm":          "Confirm rotation",
		"endpoints.disable":                 "Disable",
		"endpoints.enable":                  "Enable",
		"jobs.subtitle":                     "Manage job definitions and schedules by endpoint",
		"jobs.projects":                     "Switch endpoint",
		"jobs.endpoint_select":              "Endpoint",
		"jobs.create":                       "New job",
		"jobs.create_hint":                  "New jobs default to the selected endpoint",
		"jobs.search_placeholder":           "Search jobs...",
		"jobs.endpoint_label":               "Endpoint: ",
		"jobs.list_title":                   "Jobs",
		"jobs.list_hint":                    "Request path appends to",
		"jobs.list_hint_all":                "Job definitions across all endpoints",
		"jobs.empty":                        "No job definitions",
		"jobs.max_retries":                  "Max retries",
		"jobs.times":                        "",
		"jobs.sync_200":                     "Sync 200",
		"jobs.async_202":                    "Async 202",
		"jobs.async_202_callback":           "Async 202 (callback)",
		"jobs.trigger":                      "Trigger",
		"jobs.col.job":                      "Job",
		"jobs.col.schedule":                 "Schedule",
		"jobs.col.mode":                     "Mode",
		"jobs.col.enabled":                  "Enabled",
		"jobs.col.actions":                  "Actions",
		"jobs.field.project_id":             "Endpoint",
		"jobs.field.job_key":                "Job key",
		"jobs.field.name":                   "Job name",
		"jobs.field.target_path":            "Request path",
		"jobs.field.http_method":            "Method",
		"jobs.field.schedule_type":          "Schedule type",
		"jobs.field.cron_expr":              "Cron expression",
		"jobs.field.timezone":               "Timezone",
		"jobs.field.payload":                "Default Payload (JSON)",
		"jobs.field.max_retries":            "Max retries",
		"jobs.field.allow_async":            "Execution mode",
		"jobs.field.dispatch_ttl":           "Dispatch lease (s)",
		"jobs.field.accepted_ttl":           "Async lease (s)",
		"jobs.field.accepted_expire_policy": "Callback timeout policy",
		"jobs.policy.dead":                  "Move to dead queue and alert (recommended)",
		"jobs.policy.retry":                 "Retry automatically",
		"jobs.col.policy":                   "Callback timeout policy",
		"runs.subtitle":                     "Inspect runs and delivery attempts by endpoint and job",
		"runs.tabs":                         "Status filter",
		"runs.tab.all":                      "All",
		"runs.tab.retry":                    "Retry wait",
		"runs.tab.accepted":                 "Async running",
		"runs.tab.dead":                     "Dead queue",
		"runs.project_all":                  "All",
		"runs.filter_project":               "Filter by endpoint",
		"runs.search_placeholder":           "Search job or Run ID...",
		"runs.batch_replay":                 "Batch replay",
		"runs.list_title":                   "Runs",
		"runs.list_hint":                    "Live status and latest delivery result",
		"runs.empty":                        "No runs yet",
		"runs.detail":                       "Details",
		"runs.replay":                       "Replay",
		"runs.select_col":                   "Select",
		"runs.replay_title":                 "Replay failed tasks (%d)",
		"runs.replay_warning":               "The following failed tasks will be triggered again; original failure records remain for troubleshooting.",
		"runs.replay_confirm":               "Confirm replay",
		"runs.col.status":                   "Status",
		"runs.col.job":                      "Job",
		"runs.col.endpoint":                 "Endpoint",
		"runs.col.run_id":                   "Run ID",
		"runs.col.attempt_http":             "Attempt / HTTP",
		"runs.col.actions":                  "Actions",
		"runs.attempts_title":               "Attempts",
		"runs.attempts_empty":               "No attempts yet",
		"runs.trace":                        "Trace",
		"run_detail.title":                  "Run detail",
		"run_detail.summary":                "Summary",
		"run_detail.parent_run":             "Parent Run ID",
		"run_detail.project_id":             "Project ID",
		"run_detail.job_key":                "Job key",
		"run_detail.idempotency_key":        "Idempotency key",
		"run_detail.status":                 "Status",
		"run_detail.attempts":               "Attempts",
		"run_detail.scheduled_at":           "Scheduled at",
		"run_detail.next_run_at":            "Next run",
		"run_detail.lease_until":            "Lease until",
		"run_detail.last_http":              "Last HTTP status",
		"run_detail.last_error":             "Last error",
		"run_detail.is_replay":              "Replay",
		"run_detail.no":                     "No",
		"run_detail.trace_id":               "Trace ID",
		"run_detail.finished_at":            "Finished at",
		"run_detail.created_at":             "Created at",
		"run_detail.updated_at":             "Updated at",
		"run_detail.attempts_title":         "Attempts",
		"run_detail.attempts_hint":          "Delivery result and latency per attempt",
		"run_detail.attempts_empty":         "No attempts yet",
		"run_detail.callback_at":            "Callback at",
		"users.subtitle":                    "Manage account status and role binding",
		"users.create":                      "New user",
		"users.create_hint":                 "Initial password at least 8 chars",
		"users.search_placeholder":          "Search users...",
		"users.list_title":                  "Users",
		"users.list_hint":                   "Roles control menus and actions",
		"users.empty":                       "No users",
		"users.created_at":                  "Created",
		"users.no_roles":                    "Unassigned",
		"users.assign_roles":                "Roles",
		"users.assign_roles_title":          "Assign roles · %s",
		"users.col.username":                "Username",
		"users.col.display_name":            "Name",
		"users.col.roles":                   "Roles",
		"users.col.status":                  "Status",
		"users.col.last_login":              "Last login",
		"users.col.actions":                 "Actions",
		"users.field.username":              "Username",
		"users.field.display_name":          "Name",
		"users.field.password":              "Initial password (min 8)",
		"users.field.roles":                 "Assign roles",
		"roles.subtitle":                    "Maintain roles and menu/button permissions",
		"roles.create":                      "New role",
		"roles.create_hint":                 "Role code must be unique",
		"roles.list_title":                  "Roles",
		"roles.list_hint":                   "Menu and button permissions bound to roles",
		"roles.empty":                       "No roles",
		"roles.configure":                   "Configure",
		"roles.configure_title":             "Configure permissions · %s",
		"roles.bound":                       "Bound",
		"roles.permissions_unit":            "items",
		"roles.menu_tree":                   "Menu and button permission tree",
		"roles.save_permissions":            "Save permissions",
		"roles.col.code":                    "Role code",
		"roles.col.name":                    "Name",
		"roles.col.permissions":             "Permissions",
		"roles.col.status":                  "Status",
		"roles.col.actions":                 "Actions",
		"roles.field.code":                  "Role code",
		"roles.field.name":                  "Role name",
		"roles.field.description":           "Description",
		"menus.subtitle":                    "Manage the menu and button permission hierarchy",
		"menus.create":                      "New menu/button",
		"menus.create_hint":                 "Permission codes map to system permissions",
		"menus.empty":                       "No menus",
		"menus.collapse_all":                "Collapse all",
		"menus.expand_all":                  "Expand all",
		"menus.add_child":                   "+ Child",
		"menus.field.parent":                "Parent",
		"menus.field.parent_root":           "None (root)",
		"menus.field.name":                  "Name",
		"menus.field.type":                  "Type",
		"menus.field.perm_code":             "Permission code",
		"menus.field.path":                  "Route path",
		"menus.field.sort_order":            "Sort order",
		"menus.col.tree":                    "Menu / Button hierarchy",
		"menus.col.type":                    "Type",
		"menus.col.perm_code":               "Permission code",
		"menus.col.path":                    "Route path",
		"menus.col.actions":                 "Actions",
		"audit.col.time":                    "Time",
		"audit.col.actor":                   "Actor",
		"audit.col.action":                  "Action",
		"audit.col.target":                  "Target",
		"audit.col.summary":                 "Summary",
		"audit.col.trace_id":                "Trace ID",
		"audit.filter.action":               "Action",
		"audit.filter.all":                  "All",
		"audit.search_placeholder":          "Search actor or target...",
		"audit.empty":                       "No audit logs",
		"audit.query":                       "Search",
		"alerts.global_dingtalk":            "Global DingTalk bot",
		"alerts.enabled":                    "Enabled",
		"alerts.disabled":                   "Disabled",
		"alerts.webhook_url":                "Webhook URL",
		"alerts.secret":                     "Signing Secret",
		"alerts.secret_configured":          "Configured (masked)",
		"alerts.webhook_placeholder":        "https://oapi.dingtalk.com/robot/send?access_token=...",
		"alerts.events_title":               "Trigger events",
		"alerts.event.dead":                 "Job entered dead queue",
		"alerts.event.dead_desc":            "Exceeded max retries or non-retryable error",
		"alerts.event.timeout":              "Job execution timed out",
		"alerts.event.timeout_desc":         "No response or callback before timeout; reclaimed automatically",
		"alerts.event.endpoint":             "Repeated endpoint failures",
		"alerts.event.endpoint_desc":        "5 consecutive delivery failures for the same endpoint",
		"alerts.test":                       "Send test",
		"alerts.save":                       "Save configuration",
		"alerts.empty":                      "No global DingTalk alert configured yet. Showing default empty state.",
		"alerts.store_unavailable":          "Alert configuration service unavailable",
		"alerts.save_success":               "Alert configuration saved",
		"alerts.test_success":               "Test alert sent",
		"alerts.action_failed":              "Alert operation failed, please try again later",
		"run.status.PENDING":                "Pending",
		"run.status.RETRY_WAIT":             "Retry wait",
		"run.status.DISPATCHING":            "Dispatching",
		"run.status.ACCEPTED":               "Accepted",
		"run.status.SUCCEEDED":              "Succeeded",
		"run.status.DEAD":                   "Dead",
		"run.status.CANCELED":               "Canceled",
		apperr.MessageKeyInvalidArgument:    "Invalid request parameters",
		apperr.MessageKeyUnauthorized:       "Unauthenticated or session expired",
		apperr.MessageKeyForbidden:          "You do not have permission to perform this action",
		apperr.MessageKeyNotFound:           "The requested resource was not found",
		apperr.MessageKeyConflict:           "Resource state conflict",
		apperr.MessageKeyRateLimited:        "Too many requests, please try again later",
		apperr.MessageKeyInternal:           "Internal server error, please try again later",
	},
}

// NormalizeLocale 将任意语言标识归一化为受支持的语言，无法识别时返回默认语言。
func NormalizeLocale(raw string) string {
	candidate := strings.TrimSpace(strings.ReplaceAll(raw, "_", "-"))
	if candidate == "" {
		return DefaultLocale
	}
	lower := strings.ToLower(candidate)
	switch {
	case lower == "zh" || lower == "zh-cn" || lower == "zh-hans" || strings.HasPrefix(lower, "zh-hans-"):
		return LocaleZhCN
	case lower == "en" || lower == "en-us" || strings.HasPrefix(lower, "en-"):
		return LocaleEnUS
	default:
		return DefaultLocale
	}
}

// T 按语言标识与文案键执行翻译；支持 fmt.Sprintf 风格占位参数。
// 未知语言回退到默认语言，缺少文案时先回退默认语言字典，仍缺失则返回文案键本身。
func T(locale, key string, args ...any) string {
	resolved := NormalizeLocale(locale)
	message := lookup(resolved, key)
	if message == "" {
		message = lookup(DefaultLocale, key)
	}
	if message == "" {
		message = key
	}
	if len(args) == 0 {
		return message
	}
	return fmt.Sprintf(message, args...)
}

// ErrorMessage 根据业务错误的 MessageKey 返回当前语言下的安全文案。
// 若字典缺少该键，则回退到 AppError.DefaultMessage，绝不输出底层 Cause。
func ErrorMessage(locale string, appErr *apperr.AppError) string {
	if appErr == nil {
		return T(locale, apperr.MessageKeyInternal)
	}
	if appErr.MessageKey != "" {
		if msg := lookupTranslation(locale, appErr.MessageKey); msg != "" {
			return msg
		}
	}
	if appErr.DefaultMessage != "" {
		return appErr.DefaultMessage
	}
	return T(locale, apperr.MessageKeyInternal)
}

// ParseLocale 按优先级解析请求语言：
// ?lang= 查询参数 > x1ayu_lang Cookie > Accept-Language 请求头 > 默认 zh-CN。
// 高优先级来源出现但不受支持时继续尝试下一来源。
func ParseLocale(r *http.Request) string {
	if r == nil {
		return DefaultLocale
	}
	if raw := strings.TrimSpace(r.URL.Query().Get(QueryLangParam)); raw != "" {
		if locale, ok := matchSupported(raw); ok {
			return locale
		}
	}
	if cookie, err := r.Cookie(CookieLocaleName); err == nil {
		if locale, ok := matchSupported(cookie.Value); ok {
			return locale
		}
	}
	if locale, ok := parseAcceptLanguage(r.Header.Get("Accept-Language")); ok {
		return locale
	}
	return DefaultLocale
}

// Middleware 解析请求语言并将语言标识注入 context 供下游处理器使用。
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		locale := ParseLocale(r)
		next.ServeHTTP(w, r.WithContext(WithLocale(r.Context(), locale)))
	})
}

// WithLocale 将语言标识写入 context，非法值会被归一化为默认语言。
func WithLocale(ctx context.Context, locale string) context.Context {
	return context.WithValue(ctx, localeContextKey{}, NormalizeLocale(locale))
}

// LocaleFromContext 从 context 中读取语言标识，不存在时返回默认语言。
func LocaleFromContext(ctx context.Context) string {
	if ctx == nil {
		return DefaultLocale
	}
	locale, ok := ctx.Value(localeContextKey{}).(string)
	if !ok || locale == "" {
		return DefaultLocale
	}
	return NormalizeLocale(locale)
}

func lookup(locale, key string) string {
	catalog, ok := catalogs[locale]
	if !ok {
		return ""
	}
	return catalog[key]
}

func lookupTranslation(locale, key string) string {
	resolved := NormalizeLocale(locale)
	if msg := lookup(resolved, key); msg != "" {
		return msg
	}
	return lookup(DefaultLocale, key)
}

func matchSupported(raw string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(raw, "_", "-")))
	switch {
	case lower == "zh" || lower == "zh-cn" || lower == "zh-hans" || strings.HasPrefix(lower, "zh-hans-"):
		return LocaleZhCN, true
	case lower == "en" || lower == "en-us" || strings.HasPrefix(lower, "en-"):
		return LocaleEnUS, true
	default:
		return "", false
	}
}

type acceptLanguageEntry struct {
	locale string
	weight float64
	order  int
}

func parseAcceptLanguage(header string) (string, bool) {
	if strings.TrimSpace(header) == "" {
		return "", false
	}
	entries := make([]acceptLanguageEntry, 0, 4)
	for i, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segments := strings.Split(part, ";")
		locale, ok := matchSupported(segments[0])
		if !ok {
			continue
		}
		weight := 1.0
		for _, segment := range segments[1:] {
			segment = strings.TrimSpace(segment)
			if !strings.HasPrefix(strings.ToLower(segment), "q=") {
				continue
			}
			q, err := strconv.ParseFloat(strings.TrimSpace(segment[2:]), 64)
			if err != nil || q < 0 || q > 1 {
				weight = 0
				break
			}
			weight = q
		}
		if weight <= 0 {
			continue
		}
		entries = append(entries, acceptLanguageEntry{locale: locale, weight: weight, order: i})
	}
	if len(entries) == 0 {
		return "", false
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].weight == entries[j].weight {
			return entries[i].order < entries[j].order
		}
		return entries[i].weight > entries[j].weight
	})
	return entries[0].locale, true
}
