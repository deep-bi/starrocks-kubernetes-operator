package fe

import "testing"

func TestIsRunInSharedDataMode(t *testing.T) {
	type args struct {
		config map[string]interface{}
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "shared data mode",
			args: args{
				config: map[string]interface{}{
					"run_mode": "shared_data",
				},
			},
			want: true,
		},
		{
			name: "shared nothing mode - 1",
			args: args{
				config: map[string]interface{}{},
			},
			want: false,
		},
		{
			name: "shared nothing mode - 2",
			args: args{
				config: map[string]interface{}{
					"run_mode": "shared_nothing",
				},
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsRunInSharedDataMode(tt.args.config); got != tt.want {
				t.Errorf("IsRunInSharedDataMode() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsWarehouseExtensionEnabled(t *testing.T) {
	tests := []struct {
		name   string
		config map[string]interface{}
		want   bool
	}{
		{name: "on", config: map[string]interface{}{"enable_warehouse_extension": "true"}, want: true},
		{name: "on, written in upper case with spaces", config: map[string]interface{}{"enable_warehouse_extension": " TRUE "}, want: true},
		{name: "on, as a boolean", config: map[string]interface{}{"enable_warehouse_extension": true}, want: true},
		{name: "off", config: map[string]interface{}{"enable_warehouse_extension": "false"}},
		{name: "not set", config: map[string]interface{}{"run_mode": "shared_data"}},
		{name: "no config"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsWarehouseExtensionEnabled(tt.config); got != tt.want {
				t.Errorf("IsWarehouseExtensionEnabled() = %v, want %v", got, tt.want)
			}
		})
	}
}
