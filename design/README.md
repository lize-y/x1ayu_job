# x1ayu_job 管理台 UI 设计稿

本目录存放基于 **OpenPencil** 制作的 `x1ayu_job` 管理台设计源文件、CSS Variables 与预览图，视觉风格参考 **GitHub Primer**（Light / Dark 双模式变量）。

## 文件说明

- [x1ayu_job_ui.fig](x1ayu_job_ui.fig)：标准工程化多画板设计稿，包含 2 个页面：
  - **`Pages`**：平铺展示项目全部 8 张 `1440×900` 真实业务页面画板（4×2 网格排列，可直接总览与走查；导入 Figma 官方后亦可直接连线做 Prototype 跳转）：
    1. `01 · 登录`：登录页
    2. `02 · 概览`：今日调度统计 KPI 与最近执行记录
    3. `03 · 接入点管理`：业务网关接入点列表与双 Key 轮换
    4. `04 · 任务定义`：Cron / 手动任务列表、启停开关与手动触发
    5. `05 · 执行记录`：`job_runs` 状态筛选、死信重放与 `job_attempts` 投递明细
    6. `06 · 用户管理`：系统用户列表、状态与角色分配
    7. `07 · 角色管理`：角色列表与菜单/按钮权限配置
    8. `08 · 菜单权限`：RBAC 菜单与按钮权限树（`MENU` / `BUTTON`）
  - **`Components`**：可复用主组件库（`BrandMark`、`LangSwitch`、`Button`、`Switch`、`SearchInput`、`StatusPill`、`NeutralPill`、`SidebarTab`、`PageTab`、`Topbar`），修改主组件自动联动全部 8 张页面画板。
- [tokens.css](tokens.css)：导出的 50 个 CSS Design Tokens（`:root` 亮色默认 + `[data-semantic="dark"]` 暗色覆盖）。
- `previews/`：参考预览截图。
