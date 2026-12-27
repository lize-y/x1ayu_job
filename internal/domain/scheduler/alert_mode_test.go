package scheduler

import "testing"

func TestNormalizeAlertMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{name: "空值默认 GLOBAL", raw: "", want: AlertModeGlobal},
		{name: "空白默认 GLOBAL", raw: "  ", want: AlertModeGlobal},
		{name: "全局模式", raw: "global", want: AlertModeGlobal},
		{name: "自定义模式", raw: " CUSTOM ", want: AlertModeCustom},
		{name: "禁用模式", raw: "disabled", want: AlertModeDisabled},
		{name: "非法模式", raw: "INHERIT", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := normalizeAlertMode(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("期望返回错误，实际 got=%q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizeAlertMode 返回错误: %v", err)
			}
			if got != tt.want {
				t.Fatalf("normalizeAlertMode(%q) = %q，期望 %q", tt.raw, got, tt.want)
			}
		})
	}
}
