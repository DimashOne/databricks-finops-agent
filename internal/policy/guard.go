// Package policy holds the fixed safety rules for every request to a Databricks workspace.
package policy

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

var (
	ErrMethodNotAllowed = errors.New("this request is not allowed; only read-only SQL statements are")
	ErrHostNotAllowed   = errors.New("host is not a Databricks workspace")
	ErrUnsafeURL        = errors.New("URL failed safety validation")
	ErrSQLNotReadOnly   = errors.New("only read-only SELECT / WITH queries are permitted")
)

// workspaceDomains are the domains of Databricks workspaces on AWS, Azure and Google Cloud.
var workspaceDomains = []string{
	".cloud.databricks.com", ".gcp.databricks.com", ".azuredatabricks.net",
	".cloud.databricks.us", ".databricks.azure.us", ".databricks.azure.cn",
}

// WorkspaceHost checks a workspace URL and returns it as https://host. Tokens are sent to this host,
// so any other domain is refused, and so is the account console, which cannot run SQL.
func WorkspaceHost(raw string) (string, error) {
	raw = strings.TrimSuffix(strings.TrimSpace(raw), "/")
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%w: invalid workspace URL", ErrUnsafeURL)
	}
	if u.Scheme != "https" || u.User != nil || u.Port() != "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("%w: the workspace URL must look like https://HOST", ErrUnsafeURL)
	}
	host := strings.ToLower(u.Hostname())
	if strings.HasPrefix(host, "accounts.") || strings.HasPrefix(host, "accounts-") {
		return "", fmt.Errorf("%w: %s is the account console; use a workspace URL", ErrHostNotAllowed, host)
	}
	for _, d := range workspaceDomains {
		if strings.HasSuffix(host, d) && len(host) > len(d) {
			return "https://" + host, nil
		}
	}
	return "", fmt.Errorf("%w: %s", ErrHostNotAllowed, host)
}

const statementsPath = "/api/2.0/sql/statements/"

var (
	statementPath = regexp.MustCompile(`^/api/2\.0/sql/statements/[A-Za-z0-9-]{1,64}$`)
	chunkPath     = regexp.MustCompile(`^/api/2\.0/sql/statements/[A-Za-z0-9-]{1,64}/result/chunks/\d{1,6}$`)
	cancelPath    = regexp.MustCompile(`^/api/2\.0/sql/statements/[A-Za-z0-9-]{1,64}/cancel$`)
)

// ValidateStatementRequest allows only what a query needs: start a statement, read its state and
// result, and cancel it. Jobs, clusters, warehouses and files stay unreachable.
func ValidateStatementRequest(method, path string) error {
	switch {
	case method == http.MethodPost && (path == statementsPath || cancelPath.MatchString(path)):
	case method == http.MethodGet && (statementPath.MatchString(path) || chunkPath.MatchString(path)):
	default:
		return fmt.Errorf("%w: %s %s", ErrMethodNotAllowed, method, path)
	}
	return nil
}

var sqlMutatingRe = regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|MERGE|DROP|CREATE|ALTER|TRUNCATE|GRANT|REVOKE|CALL|EXECUTE|COPY|LOAD|OPTIMIZE|VACUUM|REFRESH|USE|SET|BEGIN|ai_query|http_request)\b`)

// ValidateReadOnlySQL rejects everything except one SELECT. All queries are fixed templates, so this
// is a second check against a mistake in a template. The grants of the identity are the real limit.
func ValidateReadOnlySQL(query string) error {
	code, err := sqlSkeleton(query)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrSQLNotReadOnly, err)
	}
	code = strings.TrimSpace(code)
	if strings.Contains(code, ";") {
		return fmt.Errorf("%w: multiple statements are forbidden", ErrSQLNotReadOnly)
	}
	first := strings.ToUpper(strings.TrimLeft(code, "( \t\r\n"))
	if !strings.HasPrefix(first, "SELECT") && !strings.HasPrefix(first, "WITH") {
		return fmt.Errorf("%w: a query must start with SELECT or WITH", ErrSQLNotReadOnly)
	}
	if m := sqlMutatingRe.FindString(code); m != "" {
		return fmt.Errorf("%w: keyword %s", ErrSQLNotReadOnly, m)
	}
	return nil
}

// sqlSkeleton removes comments and blanks out string literals and quoted identifiers in a single
// left-to-right pass, so a comment marker inside a string cannot hide code, and the reverse.
func sqlSkeleton(q string) (string, error) {
	var out strings.Builder
	for i := 0; i < len(q); {
		rest := q[i:]
		switch {
		case strings.HasPrefix(rest, "--"):
			end := strings.IndexAny(rest, "\r\n")
			if end < 0 {
				return out.String(), nil
			}
			i += end
		case strings.HasPrefix(rest, "/*"):
			end := strings.Index(rest[2:], "*/")
			if end < 0 {
				return "", errors.New("unterminated comment")
			}
			out.WriteByte(' ')
			i += end + 4
		case rest[0] == '\'' || rest[0] == '"' || rest[0] == '`':
			n := 1
			for n < len(rest) && rest[n] != rest[0] {
				if rest[n] == '\\' && rest[0] != '`' {
					n++
				}
				n++
			}
			if n >= len(rest) {
				return "", errors.New("unterminated string or identifier")
			}
			out.WriteString(" _ ")
			i += n + 1
		default:
			out.WriteByte(rest[0])
			i++
		}
	}
	return out.String(), nil
}
