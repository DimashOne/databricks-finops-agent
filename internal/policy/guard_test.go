package policy

import "testing"

func TestWorkspaceHost(t *testing.T) {
	for in, want := range map[string]string{
		"https://1234567890123456.7.gcp.databricks.com/": "https://1234567890123456.7.gcp.databricks.com",
		"acme.cloud.databricks.com":                      "https://acme.cloud.databricks.com",
		"https://ADB-1.2.azuredatabricks.net":            "https://adb-1.2.azuredatabricks.net",
	} {
		if got, err := WorkspaceHost(in); err != nil || got != want {
			t.Errorf("%s: got %q, %v", in, got, err)
		}
	}
	for _, bad := range []string{
		"", "http://acme.cloud.databricks.com", "https://accounts.gcp.databricks.com", "https://accounts.cloud.databricks.com",
		"https://acme.cloud.databricks.com.evil.example", "https://evilcloud.databricks.com", "https://.cloud.databricks.com",
		"https://u:p@acme.cloud.databricks.com", "https://acme.cloud.databricks.com:8443", "https://acme.cloud.databricks.com/api",
		"https://evil.example#.cloud.databricks.com", "https://evil.example?x=.cloud.databricks.com", "https://10.0.0.1",
	} {
		if got, err := WorkspaceHost(bad); err == nil {
			t.Errorf("%q must be refused, got %q", bad, got)
		}
	}
}

func TestValidateStatementRequest(t *testing.T) {
	const id = "/api/2.0/sql/statements/01ef-ab"
	for _, ok := range [][2]string{{"POST", "/api/2.0/sql/statements/"}, {"GET", id}, {"GET", id + "/result/chunks/3"}, {"POST", id + "/cancel"}} {
		if err := ValidateStatementRequest(ok[0], ok[1]); err != nil {
			t.Error(err)
		}
	}
	for _, bad := range [][2]string{
		{"DELETE", id}, {"POST", id}, {"GET", "/api/2.0/sql/statements/"}, {"POST", "/api/2.1/clusters/delete"}, {"GET", "/api/2.0/sql/warehouses"},
		{"GET", "/api/2.0/sql/statements/../warehouses"}, {"GET", id + "/%2e%2e"}, {"PATCH", id}, {"GET", id + "?x=1"},
	} {
		if err := ValidateStatementRequest(bad[0], bad[1]); err == nil {
			t.Errorf("%v must be refused", bad)
		}
	}
}

func TestValidateReadOnlySQL(t *testing.T) {
	for _, ok := range []string{
		"SELECT 1", "WITH a AS (SELECT 1) SELECT * FROM a", "SELECT 'DROP TABLE x; --' AS s", "SELECT `delete` FROM t -- DROP", "SELECT 1 /* ; DROP */",
	} {
		if err := ValidateReadOnlySQL(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{
		"", "DROP TABLE t", "SELECT 1; DROP TABLE t", "SELECT 1; SELECT 2", "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", "SELECT 'open",
		"SELECT /* open", "SELECT '\\'' ; DELETE FROM t", "GRANT SELECT ON t TO u", "SELECT ai_query('m', 'x')", "SET x = 1",
	} {
		if err := ValidateReadOnlySQL(bad); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
}
