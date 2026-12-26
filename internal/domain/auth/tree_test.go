package auth

import "testing"

func TestBuildMenuTree(t *testing.T) {
	t.Parallel()

	parentID := int64(10)
	orphanParentID := int64(999)

	flat := []Menu{
		{ID: 11, ParentID: &parentID, Name: "用户管理", Type: MenuTypeMenu, PermCode: "user:read", Path: "/users", SortOrder: 10},
		{ID: 10, Name: "系统管理", Type: MenuTypeMenu, PermCode: "system:manage", Path: "/", SortOrder: 0},
		{ID: 12, ParentID: &parentID, Name: "角色管理", Type: MenuTypeMenu, PermCode: "role:read", Path: "/roles", SortOrder: 20},
		{ID: 13, ParentID: &orphanParentID, Name: "孤立节点", Type: MenuTypeButton, PermCode: "orphan:write", SortOrder: 30},
	}

	tree := BuildMenuTree(flat)
	if len(tree) != 2 {
		t.Fatalf("根节点数量 = %d，期望 2", len(tree))
	}
	if tree[0].ID != 10 || len(tree[0].Children) != 2 {
		t.Fatalf("根节点及其子节点异常: %+v", tree[0])
	}
	if tree[0].Children[0].ID != 11 || tree[0].Children[1].ID != 12 {
		t.Fatalf("子节点顺序异常: %+v", tree[0].Children)
	}
	if tree[1].ID != 13 {
		t.Fatalf("孤立节点应按根节点处理，实际: %+v", tree[1])
	}
}
