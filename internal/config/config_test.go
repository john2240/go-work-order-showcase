package config

import "testing"

func TestLoadRejectsNonPositiveValues(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{name: "DATABASE_MAX_CONNECTIONS", value: "0"},
		{name: "OUTBOX_WORKERS", value: "0"},
		{name: "OUTBOX_BATCH_SIZE", value: "0"},
		{name: "OUTBOX_MAX_ATTEMPTS", value: "0"},
		{name: "INBOX_WORKERS", value: "0"},
		{name: "INBOX_BATCH_SIZE", value: "0"},
		{name: "INBOX_MAX_ATTEMPTS", value: "0"},
		{name: "COMMAND_TIMEOUT", value: "0s"},
		{name: "SHUTDOWN_TIMEOUT", value: "-1s"},
		{name: "OUTBOX_POLL_INTERVAL", value: "0s"},
		{name: "OUTBOX_LEASE", value: "-1s"},
		{name: "INBOX_POLL_INTERVAL", value: "0s"},
		{name: "INBOX_LEASE", value: "-1s"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.name, test.value)
			if _, err := Load(); err == nil {
				t.Fatalf("Load accepted %s=%s", test.name, test.value)
			}
		})
	}
}

func TestLoadFallsBackForMalformedValues(t *testing.T) {
	t.Setenv("OUTBOX_POLL_INTERVAL", "not-a-duration")
	t.Setenv("OUTBOX_WORKERS", "not-an-integer")
	config, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if config.OutboxPoll <= 0 || config.OutboxWorkers != 4 {
		t.Fatalf("unexpected fallback config: %+v", config)
	}
}
