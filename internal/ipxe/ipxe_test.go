package ipxe

import (
	"strings"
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
				"kernel /boot/kernel/",
				"/vmlinuz",
				"initrd /boot/initrd/",
				"worker.cpio.gz",
				"console=ttyS0",
				"labmanager.server=",
				"labmanager.token=",
				"labmanager.mac=",
				"boot",
			} {
				if !strings.Contains(got, want) {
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
	want := "#!ipxe\n" +
		"kernel /boot/kernel/amd64/vmlinuz labmanager.server=10.0.0.1 labmanager.token=abc123 labmanager.mac=aa:bb:cc:dd:ee:ff console=ttyS0\n" +
		"initrd /boot/initrd/amd64/worker.cpio.gz\n" +
		"boot\n"
	if got != want {
		t.Errorf("BuildScript() mismatch\ngot:\n%q\nwant:\n%q", got, want)
	}
}

func TestBootable(t *testing.T) {
	tests := []struct {
		state string
		want  bool
	}{
		{"IDLE", false},
		{"STREAMING", false},
		{"ERROR_HALT", false},
		{"ARMED_CAPTURE", true},
		{"ARMED_DEPLOY", true},
		{"", false},
		{"BOGUS", false},
	}
	for _, tt := range tests {
		t.Run(tt.state, func(t *testing.T) {
			if got := Bootable(tt.state); got != tt.want {
				t.Errorf("Bootable(%q) = %v, want %v", tt.state, got, tt.want)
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
