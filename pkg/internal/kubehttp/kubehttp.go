// Package kubehttp provides a lightweight stdlib-only HTTP client for
// in-cluster Kubernetes API calls using the pod's projected service account
// token and cluster CA bundle.
package kubehttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// ServiceAccountDir is the standard in-cluster service account mount path.
	ServiceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	// DefaultTokenFile is the standard in-cluster bearer token path.
	DefaultTokenFile = ServiceAccountDir + "/token"
	// DefaultCAFile is the standard in-cluster API server CA bundle path.
	DefaultCAFile = ServiceAccountDir + "/ca.crt"
	// DefaultTimeout is the per-request HTTP timeout when Config.Timeout is zero.
	DefaultTimeout = 30 * time.Second
	// maxResponseBytes caps response body reads from the API server.
	maxResponseBytes = 4 << 20
)

// Config configures a Kubernetes API HTTP client. Empty fields default to the
// in-cluster address (KUBERNETES_SERVICE_HOST/PORT) and service account paths.
type Config struct {
	APIServer string
	TokenFile string
	CAFile    string
	Timeout   time.Duration
}

// Client calls the Kubernetes API with a bearer token read from TokenFile on
// each request, so rotated projected tokens are picked up automatically.
type Client struct {
	APIServer string
	TokenFile string
	HTTP      *http.Client
}

// New builds a Client from config, loading the cluster CA for HTTPS servers
// and bypassing any egress proxy.
func New(config Config) (*Client, error) {
	if config.APIServer == "" {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, errors.New("not in a cluster: KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT must be set")
		}
		config.APIServer = "https://" + host + ":" + port
	}
	if config.TokenFile == "" {
		config.TokenFile = DefaultTokenFile
	}
	if config.CAFile == "" {
		config.CAFile = DefaultCAFile
	}
	timeout := config.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The API server is reached directly, never through the pod's egress proxy.
	transport.Proxy = nil
	if strings.HasPrefix(config.APIServer, "https://") {
		ca, err := os.ReadFile(config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read the cluster CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return nil, fmt.Errorf("%s holds no certificate", config.CAFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &Client{
		APIServer: config.APIServer,
		TokenFile: config.TokenFile,
		HTTP:      &http.Client{Transport: transport, Timeout: timeout},
	}, nil
}

// StatusError is a non-2xx response from the Kubernetes API server.
type StatusError struct {
	Method  string
	Path    string
	Code    int
	Message string
	Body    string
}

func (e *StatusError) Error() string {
	detail := e.Message
	if detail == "" {
		detail = e.Body
	}
	if detail == "" {
		return fmt.Sprintf("the Kubernetes API answered %d", e.Code)
	}
	return fmt.Sprintf("the Kubernetes API answered %d: %s", e.Code, detail)
}

// IsStatus reports whether err wraps a StatusError with HTTP status code.
func IsStatus(err error, code int) bool {
	var status *StatusError
	return errors.As(err, &status) && status.Code == code
}

// Do sends a JSON request to path and decodes a JSON response into result
// (when result is non-nil).
func (c *Client) Do(ctx context.Context, method, path string, body, result any) error {
	return c.DoAs(ctx, method, path, "application/json", body, result)
}

// DoAs is Do with an explicit Content-Type header (such as
// "application/merge-patch+json").
func (c *Client) DoAs(ctx context.Context, method, path, contentType string, body, result any) error {
	token, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return fmt.Errorf("read the service account token: %w", err)
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.APIServer+path, reader)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", contentType)
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	content, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes))
	if err != nil {
		return err
	}
	if response.StatusCode >= 300 {
		var failure struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(content, &failure)
		return &StatusError{
			Method:  method,
			Path:    path,
			Code:    response.StatusCode,
			Message: failure.Message,
			Body:    strings.TrimSpace(string(content)),
		}
	}
	if result != nil {
		return json.Unmarshal(content, result)
	}
	return nil
}
