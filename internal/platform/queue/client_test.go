package queue

import (
	"context"
	"testing"
)

func TestRunMigrationsValidation(t *testing.T) {
	t.Parallel()

	if err := RunMigrations(context.Background(), nil); err == nil {
		t.Fatal("连接池为空时应返回错误")
	}
}

func TestNewClientValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewClient(nil, Config{}); err == nil {
		t.Fatal("连接池为空时应返回错误")
	}
	if _, err := NewInsertOnlyClient(nil, nil); err == nil {
		t.Fatal("连接池为空时应返回错误")
	}
}

func TestCountPendingJobsValidation(t *testing.T) {
	t.Parallel()

	if _, err := CountPendingJobs(context.Background(), nil); err == nil {
		t.Fatal("连接池为空时应返回错误")
	}
}
