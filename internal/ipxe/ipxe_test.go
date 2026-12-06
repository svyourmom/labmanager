package ipxe

import (
	"testing"
)

func TestBuildScript(t *testing.T) {
	tests := []struct {
		name    string
		params  ScriptParams
		wantErr bool
	}{
		{
			name:    "empty server",
			params:  ScriptParams{Token: "tok", MAC: "aa:bb:cc:dd:ee:ff", Arch: "amd64"},
			wantErr: true,
		},
		{
			name:    "empty token",
			params:  ScriptParams{Server: "10.0.0.1", MAC: "aa:bb:cc:dd:ee:ff", Arch: "amd64"},
			wantErr: true,
		},
		{
			name:    "empty mac",
			params:  ScriptParams{Server: "10.0.0.1", Token: "tok", Arch: "amd64"},
			wantErr: true,
		},
		{
			name:    "empty arch",
			params:  ScriptParams{Server: "10.0.0.1", Token: "tok", MAC: "aa:bb:cc:dd:ee:ff"},
			wantErr: true,
		},
		{
			name:    "full script amd64",
			params:  ScriptParams{Server: "10.0.0.1", Token: "abc123", MAC: "aa:bb:cc:dd:ee:ff", Arch: "amd64"},
			wantErr: false,
		},
		{
			name:    "full script arm64",
			params:  ScriptParams{Server: "10.0.0.2", Token: "xyz789", MAC: "11:22:33:44:55:66", Arch: "arm64"},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BuildScript(tt.params)
			if tt.wantErr {
				if err == nil {
					t.Errorf("BuildScript() err = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("BuildScript() unexpected error: %v", err)
			}
			// Check that the script contains all required parts.
			for _, want := range []string{
				"#!ipxe",
				"kernel /csls/kernels/",
				"/vmlinuz",
				"initrd /csls/initrds/",
				"/initrd.img",
				"console=ttyS0",
				"labmanager.server=",
				"labmanager.token=",
				"labmanager.mac=",
				"boot",
			} {
				if !contains(got, want) {
					t.Errorf("script missing %q in:\n%s", want, got)
				}
			}
		})
	}
}

func TestBuildScriptContent(t *testing.T) {
	// Verify exact content for known inputs.
	got, err := BuildScript(ScriptParams{
		Server: "10.0.0.1", Token: "abc123", MAC: "aa:bb:cc:dd:ee:ff", Arch: "amd64",
	})
	if err != nil {
		t.Fatalf("BuildScript(): %v", err)
	}
	want := `#!ipxe
set labserver 10.0.0.1
set labtoken abc123
set labmac aa:bb:cc:dd:ee:ff

kernel /csls/kernels/amd64/vmlinuz root=/dev/ram0 console=ttyS0 labmanager.server=10.0.0.1 labmanager.token=abc123 labmanager.mac=aa:bb:cc:dd:ee:ff
initrd /csls/initrds/amd64/initrd.img
boot
`
	if got != want {
		t.Errorf("BuildScript() mismatch\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestHasPendingLease(t *testing.T) {
	tests := []struct {
		name       string
		state      string
		hasPending bool
		wantResult bool
	}{
		{"nil lease", "ARMED_CAPTURE", false, false},
		{"nil lease armed_deploy", "ARMED_DEPLOY", false, false},
		{"idle with lease", "IDLE", true, false},
		{"streaming with lease", "STREAMING", true, false},
		{"error_halt with lease", "ERROR_HALT", true, false},
		{"armed_capture with lease", "ARMED_CAPTURE", true, true},
		{"armed_deploy with lease", "ARMED_DEPLOY", true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := HasPendingLease(tt.state, tt.hasPending)
			if got != tt.wantResult {
				t.Errorf("HasPendingLease(%q, %v) = %v, want %v", tt.state, tt.hasPending, got, tt.wantResult)
			}
		})
	}
}

func TestFailClosedBody(t *testing.T) {
	want := "#!ipxe\nexit\n"
	if FailClosedBody != want {
		t.Errorf("FailClosedBody = %q, want %q", FailClosedBody, want)
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > len(substr) && (s[:len(substr)] == substr || s[len(s)-len(substr):] == substr || findSubstring(s, substr)))
}

func findSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
