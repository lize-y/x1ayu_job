# x1ayu_job 管理台 UI 设计稿

本目录存放基于 **OpenPencil** 制作的 `x1ayu_job` 管理台设计源文件、CSS Variables 与预览图，视觉风格参考 **GitHub Primer**（Light / Dark 双模式变量）。

## 文件说明

- [x1ayu_job_ui.fig](x1ayu_job_ui.fig)：标准工程化多画板设计稿，包含 3 个页面：
  - **`Pages`**：平铺展示项目全部 10 张 `1440×900` 主页面画板：
    1. `01 · 登录`：登录页
    2. `02 · 概览`：今日调度统计 KPI、最近执行记录与右上角头像下拉菜单展开态
    3. `03 · 接入点管理`：业务网关接入点列表、挂载任务数与快捷入口
    4. `04 · 任务定义`：按接入点下拉切换管理任务、启停开关与手动触发
    5. `05 · 执行记录`：按接入点与状态筛选执行流水、死信重放与投递明细
    6. `06 · 用户管理`：系统用户列表、角色绑定与启停
    7. `07 · 角色管理`：角色列表与权限配置入口
    8. `08 · 菜单权限`：RBAC 树形表格（`MENU` / `BUTTON`）
    9. `09 · 告警配置`：全局钉钉机器人配置、测试发送与触发事件勾选
    10. `10 · 审计日志`：高危操作审计流水查询
  - **`Modals`**：6 个核心表单与确认弹窗/抽屉（`M1` 注册/编辑接入点含告警策略、`M2` 双 Key 轮换、`M3` 新建任务抽屉、`M4` 死信重放确认、`M5` 新建用户与分配角色、`M6` 配置角色权限）。
  - **`Components`**：可复用主组件库（`BrandMark`、`Button`、`Switch`、`SearchInput`、`StatusPill`、`NeutralPill`、`SidebarTab`、`PageTab`、`Topbar`、`UserMenuDropdown`）。
- [tokens.css](tokens.css)：导出的 50 个 CSS Design Tokens（`:root` 亮色默认 + `[data-semantic="dark"]` 暗色覆盖）。
- `previews/`：各页面与弹窗的参考预览截图。
