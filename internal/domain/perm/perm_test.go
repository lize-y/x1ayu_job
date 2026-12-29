package perm

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"testing"
)

// TestPermConstantsMatchMigrations 校验 perm 包常量与迁移脚本预置的权限码完全一致，
// 防止新增迁移时遗漏同步常量。
func TestPermConstantsMatchMigrations(t *testing.T) {
	t.Parallel()

	all := []string{
		SystemManage, AuditRead,
		UserRead, UserWrite,
		RoleRead, RoleWrite,
		MenuRead, MenuWrite,
		SchedulerManage, EndpointRead, EndpointWrite,
		JobRead, JobWrite, JobTrigger,
		RunRead, RunReplay,
		AlertRead, AlertWrite,
		SecurityRead, SecurityWrite,
	}

	// 确认无重复取值且与迁移脚本中的预置 perm_code 集合一致。
	got := make([]string, 0, len(all))
	seen := make(map[string]struct{}, len(all))
	for _, code := range all {
		if _, dup := seen[code]; dup {
			t.Fatalf("权限码常量重复: %q", code)
		}
		seen[code] = struct{}{}
		got = append(got, code)
	}
	sort.Strings(got)

	migrationsDir := filepath.Join("..", "..", "..", "migrations")
	files, err := filepath.Glob(filepath.Join(migrationsDir, "*.sql"))
	if err != nil {
		t.Fatalf("遍历迁移脚本失败: %v", err)
	}
	if len(files) == 0 {
		t.Fatalf("未找到迁移脚本: %s", migrationsDir)
	}

	// 匹配所有 'xxx:yyy' 形式的权限码字面量。
	re := regexp.MustCompile(`'[a-z]+:[a-z]+'`)
	wantSet := make(map[string]struct{})
	for _, f := range files {
		raw, readErr := os.ReadFile(f)
		if readErr != nil {
			t.Fatalf("读取迁移脚本 %s 失败: %v", f, readErr)
		}
		for _, m := range re.FindAllString(string(raw), -1) {
			wantSet[m[1:len(m)-1]] = struct{}{}
		}
	}
	want := make([]string, 0, len(wantSet))
	for code := range wantSet {
		want = append(want, code)
	}
	sort.Strings(want)

	if len(got) != len(want) {
		t.Fatalf("权限码数量不一致: perm=%v migrations=%v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("权限码不一致: perm=%v migrations=%v", got, want)
		}
	}
}
