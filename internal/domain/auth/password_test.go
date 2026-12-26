package auth

import "testing"

func TestHashPasswordAndVerifyPassword(t *testing.T) {
	t.Parallel()

	hash, err := HashPassword("correct-horse-battery")
	if err != nil {
		t.Fatalf("HashPassword 返回错误: %v", err)
	}
	if hash == "correct-horse-battery" {
		t.Fatal("密码哈希不得与明文相同")
	}
	if !VerifyPassword(hash, "correct-horse-battery") {
		t.Fatal("正确密码应校验通过")
	}
	if VerifyPassword(hash, "wrong-password") {
		t.Fatal("错误密码不应校验通过")
	}

	if _, err := HashPassword(""); err == nil {
		t.Fatal("空密码应返回错误")
	}

	cases := []struct {
		name     string
		hash     string
		password string
	}{
		{name: "空哈希", hash: "", password: "abc"},
		{name: "空密码", hash: hash, password: ""},
		{name: "非法哈希", hash: "not-a-bcrypt-hash", password: "abc"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if VerifyPassword(tc.hash, tc.password) {
				t.Fatal("非法输入应校验失败")
			}
		})
	}
}
