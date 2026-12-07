// Package docker implements the Docker Engine HTTP boundary used by Guerite.
package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/rcarmo/guerite/go/internal/events"
)

// Object preserves arbitrary configuration in Docker inspect/create bodies.
type Object map[string]any

func AsObject(value any) Object {
	switch object := value.(type) {
	case Object:
		return object
	case map[string]any:
		return object
	default:
		return nil
	}
}
func (o Object) Object(key string) Object { return AsObject(o[key]) }
func (o Object) String(key string) string { value, _ := o[key].(string); return value }
func (o Object) Bool(key string) bool     { value, _ := o[key].(bool); return value }
func (o Object) Strings(key string) []string {
	var result []string
	values, _ := o[key].([]any)
	for _, v := range values {
		if s, ok := v.(string); ok {
			result = append(result, s)
		}
	}
	return result
}

// Error contains the Engine response, not the endpoint or request credentials.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return http.StatusText(e.Status)
	}
	return e.Message
}
func NotFound(err error) bool {
	var response *Error
	return errors.As(err, &response) && response.Status == 404
}

type Container struct {
	ID, Name, ImageID string
	Data              Object
}

func (c Container) Labels() map[string]string {
	labels := make(map[string]string)
	for key, value := range c.Data.Object("Config").Object("Labels") {
		if v, ok := value.(string); ok {
			labels[key] = v
		}
	}
	return labels
}
func (c Container) Running() bool { return c.Data.Object("State").Bool("Running") }
func (c Container) Health() string {
	return strings.ToLower(c.Data.Object("State").Object("Health").String("Status"))
}

// Client owns separate request and streaming transports. Close only idle
// connections; an active stream is owned by its context and response body.
type Client struct {
	origin, version  string
	requests, stream *http.Client
}

func Connect(ctx context.Context, endpoint string) (*Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // Engine endpoints aren't outbound HTTP proxies.
	transport.ResponseHeaderTimeout = 60 * time.Second
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" || endpoint == "unix://" {
		endpoint = "unix:///var/run/docker.sock"
	}
	if socket, ok := strings.CutPrefix(endpoint, "http+unix://"); ok {
		endpoint = "unix://" + socket
	}
	origin := endpoint
	if socket, ok := strings.CutPrefix(endpoint, "unix://"); ok {
		if socket == "" || strings.ContainsAny(socket, "?#\x00") {
			return nil, errors.New("invalid Docker socket path")
		}
		if !strings.HasPrefix(socket, "/") {
			socket = "/" + socket
		}
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 60 * time.Second}).DialContext(ctx, "unix", socket)
		}
		origin = "http://localhost"
	} else if addr, ok := strings.CutPrefix(endpoint, "tcp://"); ok {
		origin = "http://" + addr
	} else if !strings.Contains(endpoint, "://") {
		origin = "http://" + endpoint
	}
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("invalid Docker endpoint (expected unix://, tcp://, http:// or https://)")
	}
	makeClient := func(tr *http.Transport) *http.Client {
		return &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	c := &Client{origin: strings.TrimSuffix(u.String(), "/"), requests: makeClient(transport), stream: makeClient(transport.Clone())}
	var version struct {
		APIVersion string `json:"ApiVersion"`
	}
	if err := c.decode(ctx, "GET", "/version", nil, nil, &version, false); err != nil {
		c.Close()
		return nil, err
	}
	major, minor, ok := strings.Cut(version.APIVersion, ".")
	n, a := strconv.Atoi(major)
	m, b := strconv.Atoi(minor)
	if !ok || a != nil || b != nil || n != 1 || m < 24 || version.APIVersion != fmt.Sprintf("1.%d", m) {
		c.Close()
		return nil, errors.New("unsupported Docker API version")
	}
	c.version = "/v" + version.APIVersion
	return c, nil
}

func (c *Client) Close() { c.requests.CloseIdleConnections(); c.stream.CloseIdleConnections() }

func (c *Client) open(ctx context.Context, method, path string, q url.Values, body any, headers http.Header, versioned, stream bool) (io.ReadCloser, error) {
	endpoint := c.origin
	if versioned {
		endpoint += c.version
	}
	endpoint += path
	if len(q) > 0 {
		endpoint += "?" + q.Encode()
	}
	var input io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		input = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, input)
	if err != nil {
		return nil, errors.New("cannot build Docker request")
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, values := range headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	client := c.requests
	if stream {
		client = c.stream
	}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("Docker transport request failed")
	}
	if resp.StatusCode == http.StatusNotModified && method == http.MethodPost && (strings.HasSuffix(path, "/start") || strings.HasSuffix(path, "/stop")) {
		return resp.Body, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		var message struct {
			Message string `json:"message"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(&message)
		return nil, &Error{resp.StatusCode, message.Message}
	}
	return resp.Body, nil
}

func (c *Client) decode(ctx context.Context, method, path string, q url.Values, body, out any, versioned bool) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	return c.decodeDeadline(ctx, method, path, q, body, out, versioned)
}
func (c *Client) decodeDeadline(ctx context.Context, method, path string, q url.Values, body, out any, versioned bool) error {
	response, err := c.open(ctx, method, path, q, body, nil, versioned, false)
	if err != nil {
		return err
	}
	defer response.Close()
	if out == nil {
		_, err = io.Copy(io.Discard, response)
		return err
	}
	dec := json.NewDecoder(response)
	dec.UseNumber()
	return dec.Decode(out)
}
func containerPath(id string) string { return "/containers/" + url.PathEscape(id) }

func (c *Client) Inspect(ctx context.Context, id string) (Container, error) {
	var data Object
	err := c.decode(ctx, "GET", containerPath(id)+"/json", nil, nil, &data, true)
	if err != nil {
		return Container{}, err
	}
	item := Container{data.String("Id"), strings.TrimPrefix(data.String("Name"), "/"), data.String("Image"), data}
	if item.ID == "" {
		return Container{}, errors.New("Docker inspect did not prove container identity")
	}
	return item, nil
}

func (c *Client) List(ctx context.Context, all bool, label string) ([]Container, error) {
	q := url.Values{"all": {"0"}, "limit": {"-1"}, "size": {"0"}, "trunc": {"0"}}
	if all {
		q.Set("all", "1")
	}
	if label != "" {
		b, _ := json.Marshal(map[string][]string{"label": {label}})
		q.Set("filters", string(b))
	}
	var rows []struct {
		ID string `json:"Id"`
	}
	if err := c.decode(ctx, "GET", "/containers/json", q, nil, &rows, true); err != nil {
		return nil, err
	}
	result := make([]Container, 0, len(rows))
	for _, row := range rows {
		item, err := c.Inspect(ctx, row.ID)
		if NotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if item.ID != row.ID || item.Name == "" {
			return nil, errors.New("container identity changed during list")
		}
		result = append(result, item)
	}
	return result, nil
}

func (c *Client) Image(ctx context.Context, ref string) (Object, error) {
	var image Object
	err := c.decode(ctx, "GET", "/images/"+url.PathEscape(ref)+"/json", nil, nil, &image, true)
	return image, err
}

func (c *Client) Pull(ctx context.Context, ref string) (Object, error) {
	image, tag := ref, "latest"
	if name, digest, ok := strings.Cut(ref, "@"); ok {
		image, tag = name, digest
	} else if split := strings.LastIndexByte(ref, ':'); split > strings.LastIndexByte(ref, '/') {
		image, tag = ref[:split], ref[split+1:]
	}
	var headers http.Header
	if auth, err := registryHeader(ctx, image); err != nil {
		return nil, err
	} else if auth != "" {
		headers = http.Header{"X-Registry-Auth": {auth}}
	}
	response, err := c.open(ctx, "POST", "/images/create", url.Values{"fromImage": {image}, "tag": {tag}}, nil, headers, true, false)
	if err != nil {
		return nil, err
	}
	defer response.Close()
	decoder := json.NewDecoder(response)
	for {
		var progress struct {
			Error string `json:"error"`
		}
		err = decoder.Decode(&progress)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if progress.Error != "" {
			return nil, errors.New(progress.Error)
		}
	}
	if ref == image {
		ref = image + ":" + tag
	}
	return c.Image(ctx, ref)
}

func (c *Client) Rename(ctx context.Context, id, name string) error {
	return c.decode(ctx, "POST", containerPath(id)+"/rename", url.Values{"name": {name}}, nil, nil, true)
}
func (c *Client) Start(ctx context.Context, id string) error {
	return c.decode(ctx, "POST", containerPath(id)+"/start", nil, nil, nil, true)
}
func (c *Client) Stop(ctx context.Context, id string, timeout *int64) error {
	return c.decode(ctx, "POST", containerPath(id)+"/stop", timeoutParam(timeout), nil, nil, true)
}
func (c *Client) Restart(ctx context.Context, id string) error {
	seconds := int64(10)
	return c.decode(ctx, "POST", containerPath(id)+"/restart", timeoutParam(&seconds), nil, nil, true)
}
func timeoutParam(seconds *int64) url.Values {
	if seconds == nil {
		return nil
	}
	return url.Values{"t": {strconv.FormatInt(*seconds, 10)}}
}
func pythonBool(value bool) string {
	if value {
		return "True"
	}
	return "False"
}
func (c *Client) Remove(ctx context.Context, id string, force bool) error {
	return c.decode(ctx, "DELETE", containerPath(id), url.Values{"force": {pythonBool(force)}, "v": {"False"}, "link": {"False"}}, nil, nil, true)
}
func (c *Client) Create(ctx context.Context, name string, body Object) (string, error) {
	var result struct {
		ID string `json:"Id"`
	}
	if err := c.decode(ctx, "POST", "/containers/create", url.Values{"name": {name}}, body, &result, true); err != nil {
		return "", err
	}
	if result.ID == "" {
		return "", errors.New("Docker create returned no container ID")
	}
	return result.ID, nil
}
func (c *Client) ConnectNetwork(ctx context.Context, network, id string, endpoint Object) error {
	path := "/networks/" + url.PathEscape(network) + "/connect"
	return c.decode(ctx, "POST", path, nil, Object{"Container": id, "EndpointConfig": endpoint}, nil, true)
}

func (c *Client) DisconnectNetwork(ctx context.Context, network, id string) error {
	path := "/networks/" + url.PathEscape(network) + "/disconnect"
	return c.decode(ctx, "POST", path, nil, Object{"Container": id, "Force": false}, nil, true)
}
func (c *Client) RemoveImage(ctx context.Context, id string) error {
	return c.decode(ctx, "DELETE", "/images/"+url.PathEscape(id), url.Values{"force": {"False"}, "noprune": {"False"}}, nil, nil, true)
}
func (c *Client) PruneImages(ctx context.Context, timeout *int64) (Object, error) {
	defaultSeconds := int64(180)
	if timeout == nil || *timeout <= 0 {
		timeout = &defaultSeconds
	}
	if timeout != nil {
		var limit time.Duration
		if *timeout > 0 && *timeout <= int64((1<<63-1)/time.Second) {
			limit = time.Duration(*timeout) * time.Second
		}
		if limit > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, limit)
			defer cancel()
		}
	}
	var result Object
	err := c.decodeDeadline(ctx, "POST", "/images/prune", url.Values{"filters": {`{"dangling":["false"]}`}}, nil, &result, true)
	return result, err
}

type ExitError struct{ Code int }

func (e *ExitError) Error() string { return fmt.Sprintf("Docker exec exit %d", e.Code) }
func (c *Client) Hook(ctx context.Context, id, command string) error {
	var result struct {
		ID string `json:"Id"`
	}
	body := Object{"Cmd": []string{"sh", "-c", command}, "AttachStdout": true, "AttachStderr": true, "Tty": false}
	if err := c.decodeDeadline(ctx, "POST", containerPath(id)+"/exec", nil, body, &result, true); err != nil {
		return err
	}
	if result.ID == "" {
		return errors.New("Docker exec returned no ID")
	}
	path := "/exec/" + url.PathEscape(result.ID)
	// The monitor does not use stdout. Detach and check completion under
	// the same deadline, avoiding a hijacked Docker HTTP stream.
	if err := c.decodeDeadline(ctx, "POST", path+"/start", nil, Object{"Detach": true, "Tty": false}, nil, true); err != nil {
		return err
	}
	for {
		var status struct {
			ExitCode *int
			Running  *bool
		}
		if err := c.decodeDeadline(ctx, "GET", path+"/json", nil, nil, &status, true); err != nil {
			return err
		}
		if status.Running == nil {
			return errors.New("Docker exec did not return running state")
		}
		if !*status.Running {
			if status.ExitCode == nil {
				return errors.New("Docker exec did not return an exit code")
			}
			if *status.ExitCode != 0 && *status.ExitCode != 75 {
				return &ExitError{Code: *status.ExitCode}
			}
			return nil
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) Events(ctx context.Context, handle func(events.Event)) error {
	response, err := c.open(ctx, "GET", "/events", nil, nil, nil, true, true)
	if err != nil {
		return err
	}
	defer response.Close()
	decoder := json.NewDecoder(response)
	for {
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return err
		}
		if len(raw) == 0 || raw[0] != '{' {
			continue
		}
		var event events.Event
		if json.Unmarshal(raw, &event) == nil {
			handle(event)
		}
	}
}
