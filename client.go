package netivot

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const defaultMaxResponseBytes int64 = 10 * 1024 * 1024 // 10 MiB

type Client struct {
	baseURL          string
	tenantID         string
	bearerToken      string
	httpClient       *http.Client
	retryPolicy      RetryPolicy
	maxResponseBytes int64
}

type Option func(*Client)

func WithTenant(tenantID string) Option {
	return func(c *Client) {
		if strings.TrimSpace(tenantID) != "" {
			c.tenantID = tenantID
		}
	}
}

func WithBearerToken(token string) Option {
	return func(c *Client) { c.bearerToken = token }
}

func WithHTTPClient(httpClient *http.Client) Option {
	return func(c *Client) {
		if httpClient != nil {
			c.httpClient = httpClient
		}
	}
}

func WithRetryPolicy(policy RetryPolicy) Option {
	return func(c *Client) {
		if policy.MaxAttempts >= 1 {
			c.retryPolicy = policy
		}
	}
}

func WithMaxResponseBytes(limit int64) Option {
	return func(c *Client) {
		if limit > 0 {
			c.maxResponseBytes = limit
		}
	}
}

func NewClient(baseURL string, opts ...Option) *Client {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	c := &Client{
		baseURL:          strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		tenantID:         "default",
		httpClient:       &http.Client{Timeout: 15 * time.Second, Transport: transport},
		retryPolicy:      RetryPolicy{MaxAttempts: 3, BaseDelayMs: 100, MaxDelayMs: 2000},
		maxResponseBytes: defaultMaxResponseBytes,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *Client) StartExecution(ctx context.Context, workflowName string, payload any, opts *StartOptions) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(workflowName) == "" {
		return nil, fmt.Errorf("netivot: workflowName must not be blank")
	}
	idem, err := newUUID()
	if err != nil {
		return nil, err
	}
	corr, err := newUUID()
	if err != nil {
		return nil, err
	}
	tenant := c.tenantID
	trace := ""
	traceparent := ""
	if opts != nil {
		if strings.TrimSpace(opts.IdempotencyKey) != "" {
			idem = opts.IdempotencyKey
		}
		if strings.TrimSpace(opts.CorrelationID) != "" {
			corr = opts.CorrelationID
		}
		if strings.TrimSpace(opts.TenantID) != "" {
			tenant = opts.TenantID
		}
		trace = opts.TraceID
		traceparent = opts.Traceparent
	}

	headers := map[string]string{
		"Idempotency-Key":  idem,
		"X-Correlation-Id": corr,
		"X-Tenant-Id":      tenant,
	}
	if trace != "" {
		headers["X-Trace-Id"] = trace
	}
	if traceparent != "" {
		headers["traceparent"] = traceparent
	}

	var out ExecutionSnapshot
	path := "/v1/workflows/" + url.PathEscape(workflowName) + "/executions"
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, payload, headers, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) ResumeExecution(ctx context.Context, correlationID, event string, data map[string]any, opts *ResumeOptions) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(correlationID) == "" {
		return nil, fmt.Errorf("netivot: correlationID must not be blank")
	}
	if strings.TrimSpace(event) == "" {
		return nil, fmt.Errorf("netivot: event must not be blank")
	}
	idem, err := newUUID()
	if err != nil {
		return nil, err
	}
	tenant := c.tenantID
	trace := ""
	traceparent := ""
	if opts != nil {
		if strings.TrimSpace(opts.IdempotencyKey) != "" {
			idem = opts.IdempotencyKey
		}
		if strings.TrimSpace(opts.TenantID) != "" {
			tenant = opts.TenantID
		}
		trace = opts.TraceID
		traceparent = opts.Traceparent
	}
	if data == nil {
		data = map[string]any{}
	}
	body := map[string]any{"event": event, "data": data}
	headers := map[string]string{
		"Idempotency-Key": idem,
		"X-Tenant-Id":     tenant,
	}
	if trace != "" {
		headers["X-Trace-Id"] = trace
	}
	if traceparent != "" {
		headers["traceparent"] = traceparent
	}

	var out ExecutionSnapshot
	path := "/v1/workflows/resume/" + url.PathEscape(correlationID)
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, body, headers, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) GetExecution(ctx context.Context, executionID string, opts *RequestOptions) (*ExecutionDetails, error) {
	if strings.TrimSpace(executionID) == "" {
		return nil, fmt.Errorf("netivot: executionID must not be blank")
	}
	tenant := c.tenantID
	headers := map[string]string{"X-Tenant-Id": tenant}
	if opts != nil {
		if strings.TrimSpace(opts.TenantID) != "" {
			headers["X-Tenant-Id"] = opts.TenantID
		}
		if opts.TraceID != "" {
			headers["X-Trace-Id"] = opts.TraceID
		}
		if opts.Traceparent != "" {
			headers["traceparent"] = opts.Traceparent
		}
	}
	var out ExecutionDetails
	path := "/v1/executions/" + url.PathEscape(executionID)
	if err := c.doJSONWithRetry(ctx, http.MethodGet, path, nil, headers, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) WaitForCompletion(ctx context.Context, executionID string, opts *RequestOptions) (*ExecutionDetails, error) {
	interval := 100 * time.Millisecond
	for {
		details, err := c.GetExecution(ctx, executionID, opts)
		if err != nil {
			return nil, err
		}
		if details.Execution.Status.IsTerminal() {
			return details, nil
		}
		jitter := time.Duration(cryptoRandInt63n(int64(interval/2)+1)) * time.Nanosecond
		timer := time.NewTimer(interval + jitter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if interval < time.Second {
			interval *= 2
			if interval > time.Second {
				interval = time.Second
			}
		}
	}
}

func (c *Client) ListWorkflows(ctx context.Context) ([]WorkflowSummary, error) {
	var out []WorkflowSummary
	if err := c.doJSONWithRetry(ctx, http.MethodGet, "/v1/workflows", nil, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) ForceCompensate(ctx context.Context, executionID, reason string) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(executionID) == "" {
		return nil, fmt.Errorf("netivot: executionID must not be blank")
	}
	idem, err := newUUID()
	if err != nil {
		return nil, err
	}
	var out ExecutionSnapshot
	path := "/v1/admin/executions/" + url.PathEscape(executionID) + "/compensate"
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, map[string]string{"reason": reason}, map[string]string{"Idempotency-Key": idem}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) RetryExecution(ctx context.Context, executionID string) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(executionID) == "" {
		return nil, fmt.Errorf("netivot: executionID must not be blank")
	}
	idem, err := newUUID()
	if err != nil {
		return nil, err
	}
	var out ExecutionSnapshot
	path := "/v1/admin/executions/" + url.PathEscape(executionID) + "/retry"
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, nil, map[string]string{"Idempotency-Key": idem}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateTenant(ctx context.Context, id, name string, metadata map[string]any) (*Tenant, error) {
	if strings.TrimSpace(id) == "" || strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("netivot: id and name must not be blank")
	}
	if metadata == nil {
		metadata = map[string]any{}
	}
	var out Tenant
	body := map[string]any{"id": id, "name": name, "metadata": metadata}
	if err := c.doJSONWithRetry(ctx, http.MethodPost, "/v1/admin/tenants", body, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) ListTenants(ctx context.Context) ([]Tenant, error) {
	var out []Tenant
	if err := c.doJSONWithRetry(ctx, http.MethodGet, "/v1/admin/tenants", nil, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) UpdateTenantStatus(ctx context.Context, tenantID string, status TenantStatus) (*Tenant, error) {
	if strings.TrimSpace(tenantID) == "" {
		return nil, fmt.Errorf("netivot: tenantID must not be blank")
	}
	var out Tenant
	path := "/v1/admin/tenants/" + url.PathEscape(tenantID) + "/status"
	if err := c.doJSONWithRetry(ctx, http.MethodPatch, path, map[string]string{"status": string(status)}, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) PollTask(ctx context.Context, queueName, workerID string, leaseMs int64, opts *RequestOptions) (*PollTaskResponse, error) {
	if strings.TrimSpace(queueName) == "" {
		return nil, fmt.Errorf("netivot: queueName must not be blank")
	}
	if strings.TrimSpace(workerID) == "" {
		return nil, fmt.Errorf("netivot: workerID must not be blank")
	}
	if leaseMs <= 0 {
		leaseMs = 30_000
	}
	var out PollTaskResponse
	// PollTask claims a task lease; never auto-retry on lost response to avoid double-claiming.
	rawBody, err := json.Marshal(map[string]any{
		"queue_name": queueName,
		"worker_id":  workerID,
		"lease_ms":   leaseMs,
	})
	if err != nil {
		return nil, err
	}
	if err := c.doJSONOnce(ctx, http.MethodPost, "/v1/tasks/poll", rawBody, c.buildRequestHeaders(opts, ""), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CompleteTask(ctx context.Context, taskID, taskToken string, result map[string]any, opts *RequestOptions) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(taskID) == "" || strings.TrimSpace(taskToken) == "" {
		return nil, fmt.Errorf("netivot: taskID and taskToken must not be blank")
	}
	if result == nil {
		result = map[string]any{}
	}
	var out ExecutionSnapshot
	path := "/v1/tasks/" + url.PathEscape(taskID) + "/complete"
	headers := c.buildRequestHeaders(opts, "task-complete:"+taskID+":"+taskToken)
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, map[string]any{
		"task_token": taskToken,
		"result":     result,
	}, headers, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) HeartbeatTask(ctx context.Context, taskID, taskToken string, leaseMs int64, opts *RequestOptions) (bool, error) {
	if strings.TrimSpace(taskID) == "" || strings.TrimSpace(taskToken) == "" {
		return false, fmt.Errorf("netivot: taskID and taskToken must not be blank")
	}
	if leaseMs <= 0 {
		leaseMs = 30_000
	}
	rawBody, err := json.Marshal(map[string]any{
		"task_token": taskToken,
		"lease_ms":   leaseMs,
	})
	if err != nil {
		return false, err
	}
	var out struct {
		Renewed bool `json:"renewed"`
	}
	path := "/v1/tasks/" + url.PathEscape(taskID) + "/heartbeat"
	// Heartbeat is time-bounded by the lease window; fail fast with noRetry.
	if err := c.doJSONOnce(ctx, http.MethodPost, path, rawBody, c.buildRequestHeaders(opts, ""), &out); err != nil {
		return false, err
	}
	return out.Renewed, nil
}

func (c *Client) FailTask(ctx context.Context, taskID, taskToken, errorMessage string, opts *RequestOptions) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(taskID) == "" || strings.TrimSpace(taskToken) == "" {
		return nil, fmt.Errorf("netivot: taskID and taskToken must not be blank")
	}
	var out ExecutionSnapshot
	path := "/v1/tasks/" + url.PathEscape(taskID) + "/fail"
	headers := c.buildRequestHeaders(opts, "task-fail:"+taskID+":"+taskToken)
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, map[string]any{
		"task_token":    taskToken,
		"error_message": errorMessage,
	}, headers, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) UpdateWorkflow(ctx context.Context, workflowName, executionID, event string, data map[string]any, opts *ResumeOptions) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(workflowName) == "" || strings.TrimSpace(executionID) == "" || strings.TrimSpace(event) == "" {
		return nil, fmt.Errorf("netivot: workflowName, executionID, and event must not be blank")
	}
	var reqOpts *RequestOptions
	var idem string
	if opts != nil {
		reqOpts = &RequestOptions{TenantID: opts.TenantID, TraceID: opts.TraceID, Traceparent: opts.Traceparent}
		idem = opts.IdempotencyKey
	}
	if strings.TrimSpace(idem) == "" {
		var err error
		idem, err = newUUID()
		if err != nil {
			return nil, err
		}
	}
	if data == nil {
		data = map[string]any{}
	}
	var out ExecutionSnapshot
	path := "/v1/workflows/" + url.PathEscape(workflowName) + "/executions/" + url.PathEscape(executionID) + "/update"
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, map[string]any{
		"event": event,
		"data":  data,
	}, c.buildRequestHeaders(reqOpts, idem), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) QueryWorkflow(ctx context.Context, workflowName, executionID, expression string, opts *RequestOptions) (*QueryWorkflowResponse, error) {
	if strings.TrimSpace(workflowName) == "" || strings.TrimSpace(executionID) == "" || strings.TrimSpace(expression) == "" {
		return nil, fmt.Errorf("netivot: workflowName, executionID, and expression must not be blank")
	}
	var out QueryWorkflowResponse
	path := "/v1/workflows/" + url.PathEscape(workflowName) + "/executions/" + url.PathEscape(executionID) + "/query"
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, map[string]any{
		"expression": expression,
	}, c.buildRequestHeaders(opts, ""), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) buildRequestHeaders(opts *RequestOptions, idempotencyKey string) map[string]string {
	tenant := c.tenantID
	headers := map[string]string{}
	if opts != nil {
		if strings.TrimSpace(opts.TenantID) != "" {
			tenant = opts.TenantID
		}
		if strings.TrimSpace(opts.TraceID) != "" {
			headers["X-Trace-Id"] = opts.TraceID
		}
		if strings.TrimSpace(opts.Traceparent) != "" {
			headers["traceparent"] = opts.Traceparent
		}
	}
	headers["X-Tenant-Id"] = tenant
	if strings.TrimSpace(idempotencyKey) != "" {
		headers["Idempotency-Key"] = idempotencyKey
	}
	return headers
}

func (c *Client) SendSignal(ctx context.Context, correlationID, signalName string, payload map[string]any, opts *RequestOptions) (map[string]any, error) {
	if strings.TrimSpace(correlationID) == "" || strings.TrimSpace(signalName) == "" {
		return nil, fmt.Errorf("netivot: correlationID and signalName must not be blank")
	}
	if payload == nil {
		payload = map[string]any{}
	}
	var out map[string]any
	path := "/v1/workflows/signals/" + url.PathEscape(correlationID) + "/" + url.PathEscape(signalName)
	err := c.doJSONWithRetry(ctx, http.MethodPost, path, payload, c.buildRequestHeaders(opts, ""), &out)
	return out, err
}

func (c *Client) ListHumanTasks(ctx context.Context, opts *RequestOptions) ([]map[string]any, error) {
	var out []map[string]any
	err := c.doJSONWithRetry(ctx, http.MethodGet, "/v1/human-tasks", nil, c.buildRequestHeaders(opts, ""), &out)
	return out, err
}

func (c *Client) CompleteHumanTask(ctx context.Context, taskID string, approved bool, formData map[string]any, opts *RequestOptions) (*ExecutionSnapshot, error) {
	if strings.TrimSpace(taskID) == "" {
		return nil, fmt.Errorf("netivot: taskID must not be blank")
	}
	if formData == nil {
		formData = map[string]any{}
	}
	var out ExecutionSnapshot
	path := "/v1/human-tasks/" + url.PathEscape(taskID) + "/complete"
	if err := c.doJSONWithRetry(ctx, http.MethodPost, path, map[string]any{
		"approved":  approved,
		"form_data": formData,
	}, c.buildRequestHeaders(opts, ""), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) doJSONWithRetry(ctx context.Context, method, path string, body any, headers map[string]string, out any) error {
	maxAttempts := c.retryPolicy.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var rawBody []byte
	if body != nil {
		var err error
		rawBody, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("netivot: marshal request: %w", err)
		}
	}

	for attempt := 1; ; attempt++ {
		err := c.doJSONOnce(ctx, method, path, rawBody, headers, out)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || attempt >= maxAttempts {
			return err
		}
		var apiErr *APIError
		if errors.As(err, &apiErr) && !apiErr.IsRetryable() {
			return err
		}

		base := c.retryPolicy.BaseDelayMs
		if base <= 0 {
			base = 100
		}
		capMs := c.retryPolicy.MaxDelayMs
		if capMs < base {
			capMs = 2000
		}
		exp := base << min(attempt-1, 10)
		if exp > capMs {
			exp = capMs
		}
		sleepMs := cryptoRandInt63n(exp + 1)
		timer := time.NewTimer(time.Duration(sleepMs) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) doJSONOnce(ctx context.Context, method, path string, rawBody []byte, headers map[string]string, out any) error {
	if c.baseURL == "" {
		return fmt.Errorf("netivot: baseURL must not be blank")
	}
	var reader io.Reader
	if rawBody != nil {
		reader = bytes.NewReader(rawBody)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return fmt.Errorf("netivot: build request: %w", err)
	}
	if rawBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("netivot: http call: %w", err)
	}
	defer resp.Body.Close()

	limited := io.LimitReader(resp.Body, c.maxResponseBytes+1)
	respBytes, err := io.ReadAll(limited)
	if err != nil {
		return fmt.Errorf("netivot: read response: %w", err)
	}
	if int64(len(respBytes)) > c.maxResponseBytes {
		return fmt.Errorf("netivot: response body exceeds max limit (%d bytes)", c.maxResponseBytes)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := &APIError{StatusCode: resp.StatusCode, Code: fmt.Sprintf("HTTP_%d", resp.StatusCode), Message: string(respBytes)}
		_ = json.Unmarshal(respBytes, apiErr)
		return apiErr
	}

	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("netivot: decode response: %w", err)
		}
	}
	return nil
}

func newUUID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("netivot: csprng failure generating uuid: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func cryptoRandInt63n(max int64) int64 {
	if max <= 1 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(max))
	if err != nil {
		return 0
	}
	return n.Int64()
}
