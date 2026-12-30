package etcd

import (
	"os"
	"strings"
	"testing"
)

func TestPasswordGoesOnlyWhereItIsSafe(t *testing.T) {
	password := t.TempDir() + "/password"
	if err := os.WriteFile(password, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for endpoint, ok := range map[string]bool{
		"https://etcd.example:2379": true,
		"http://127.0.0.1:2379":     true,
		"127.0.0.1:2379":            true,
		"http://localhost:2379":     true,
		"http://[::1]:2379":         true,
		"http://etcd.example:2379":  false,
		"etcd.example:2379":         false,
		"http://127.0.0.1.evil:1":   false,
	} {
		cfg, err := clientConfig(Config{Endpoints: []string{"https://a:1", endpoint}, Username: "u", PasswordFile: password})
		if ok != (err == nil) {
			t.Errorf("%s: %v", endpoint, err)
		}
		if err == nil && (cfg.Username != "u" || cfg.Password != "secret") {
			t.Errorf("%s: user %q", endpoint, cfg.Username)
		}
		if _, err := clientConfig(Config{Endpoints: []string{endpoint}}); err != nil {
			t.Errorf("%s without a password: %v", endpoint, err)
		}
	}
}

func TestIncompleteSettingsAreRefused(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/empty", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for want, cfg := range map[string]Config{
		"password file":  {Username: "u"},
		"user":           {PasswordFile: dir + "/empty"},
		"empty":          {Username: "u", PasswordFile: dir + "/empty"},
		"no such file":   {Username: "u", PasswordFile: dir + "/none"},
		"certificate":    {CAPath: "ca", ClientCertPath: "cert"},
		"without the CA": {ClientCertPath: "cert", ClientKeyPath: "key"},
	} {
		cfg.Endpoints = []string{"127.0.0.1:1"}
		if _, err := clientConfig(cfg); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
	}
}
