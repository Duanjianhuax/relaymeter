package config

import "testing"

func TestLoadMissingEncKey(t *testing.T) {
	t.Setenv("RELAYMETER_ENC_KEY", "")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error when RELAYMETER_ENC_KEY missing")
	}
	if got := err.Error(); !contains(got, "RELAYMETER_ENC_KEY") {
		t.Fatalf("error should name the missing env: %s", got)
	}
}

func TestLoadDecodesHexKey(t *testing.T) {
	t.Setenv("RELAYMETER_ENC_KEY", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	c, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(c.EncKey) != 32 {
		t.Fatalf("key len = %d, want 32", len(c.EncKey))
	}
}

func TestLoadRawKey(t *testing.T) {
	t.Setenv("RELAYMETER_ENC_KEY", "0123456789abcdef0123456789abcdef")
	c, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(c.EncKey) != 32 {
		t.Fatalf("key len = %d, want 32", len(c.EncKey))
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
