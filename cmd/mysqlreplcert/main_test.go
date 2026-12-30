package main

import (
	"os"
	"testing"
	"time"
)

func TestExternalMySQLReplicationCertification(t *testing.T) {
	if os.Getenv("MKDD_EXTERNAL_MYSQL_CERT") != "1" {
		t.Skip("set MKDD_EXTERNAL_MYSQL_CERT=1 to run external MySQL replication certification")
	}
	cfg := certConfig{
		MySQLAddr:     envOr("MKDD_EXTERNAL_MYSQL_ADDR", "127.0.0.1:33062"),
		MySQLUser:     envOr("MKDD_EXTERNAL_MYSQL_USER", "root"),
		MySQLPassword: envOr("MKDD_EXTERNAL_MYSQL_PASSWORD", "mkddb"),
		MySQLReplHost: envOr("MKDD_EXTERNAL_MYSQL_REPL_HOST", "host.docker.internal"),
		Timeout:       30 * time.Second,
	}
	rep := runCertification(cfg)
	if !rep.Passed {
		t.Fatalf("certification failed: %+v", rep)
	}
	for _, c := range rep.Cases {
		if c.Status != "passed" {
			t.Fatalf("case %s status=%s detail=%s error=%s", c.Name, c.Status, c.Detail, c.Error)
		}
	}
}

func TestLocalRouterFencingModel(t *testing.T) {
	c := runCase("local-router-fencing-model", func() (string, error) {
		return certLocalRouterFencingModel(20 * time.Second)
	})
	if c.Status != "passed" {
		t.Fatalf("local router fencing cert status=%s error=%s detail=%s", c.Status, c.Error, c.Detail)
	}
}
