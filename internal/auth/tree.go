package auth

// BuildMenuTree 将按排序号返回的扁平菜单列表组装为树形结构。
// 父节点不存在或形成自引用时，该节点按根节点处理。
func BuildMenuTree(flat []Menu) []Menu {
	exists := make(map[int64]bool, len(flat))
	for i := range flat {
		exists[flat[i].ID] = true
	}

	children := make(map[int64][]Menu)
	roots := make([]Menu, 0)
	for i := range flat {
		node := flat[i]
		node.Children = []Menu{}
		if node.ParentID != nil && exists[*node.ParentID] && *node.ParentID != node.ID {
			children[*node.ParentID] = append(children[*node.ParentID], node)
			continue
		}
		roots = append(roots, node)
	}

	var attach func(node Menu, path map[int64]bool) Menu
	attach = func(node Menu, path map[int64]bool) Menu {
		if path[node.ID] {
			node.Children = []Menu{}
			return node
		}
		kids := children[node.ID]
		if len(kids) == 0 {
			node.Children = []Menu{}
			return node
		}
		path[node.ID] = true
		node.Children = make([]Menu, 0, len(kids))
		for i := range kids {
			node.Children = append(node.Children, attach(kids[i], path))
		}
		delete(path, node.ID)
		return node
	}

	for i := range roots {
		roots[i] = attach(roots[i], make(map[int64]bool))
	}
	return roots
}
