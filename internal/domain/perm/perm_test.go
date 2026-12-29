package perm

import "testing"

// TestPermCatalogConsistency 校验静态权限目录无重复、无空值且与 AllCodes / IsValid 保持一致。
func TestPermCatalogConsistency(t *testing.T) {
	t.Parallel()

	groups := Catalog()
	if len(groups) == 0 {
		t.Fatal("静态权限目录不能为空")
	}

	seen := make(map[string]struct{})
	for _, g := range groups {
		if g.Key == "" || g.Name == "" {
			t.Fatalf("权限分组元数据不完整: %+v", g)
		}
		for _, item := range g.Items {
			if item.Code == "" || item.Name == "" {
				t.Fatalf("权限项元数据不完整: %+v", item)
			}
			if _, dup := seen[item.Code]; dup {
				t.Fatalf("静态权限目录存在重复权限码: %q", item.Code)
			}
			seen[item.Code] = struct{}{}
			if !IsValid(item.Code) {
				t.Fatalf("IsValid 应识别权限码 %q", item.Code)
			}
		}
	}

	all := AllCodes()
	if len(all) < len(seen) {
		t.Fatalf("AllCodes 数量(%d)不应少于目录权限项(%d)", len(all), len(seen))
	}
	for _, code := range all {
		if !IsValid(code) {
			t.Fatalf("AllCodes 包含未识别权限码 %q", code)
		}
	}
	if IsValid("menu:read") || IsValid("unknown:perm") {
		t.Fatal("已下线或未知权限码不应通过 IsValid 校验")
	}
}
