package selfhost

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Client retrieves one ticket per request. Keep the endpoint and its
// credential bound to the same trusted node as the selector candidates.
type Client struct {
	endpoint string
	token    string
	http     *http.Client
}

// Keep the bearer credential out of ordinary and Go-syntax debug output.
func (Client) String() string     { return "selfhost.Client{redacted}" }
func (c Client) GoString() string { return c.String() }

// NewClient requires an absolute HTTPS URL ending in TicketPath. Names and
// chains are verified against the supplied CA pool or system roots if nil.
func NewClient(endpoint, token string, roots *x509.CertPool) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		strings.HasSuffix(u.Host, ":") || endpoint != "https://"+u.Host+TicketPath || !validToken(token) {
		return nil, ErrConfig
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, ErrConfig
		}
	}
	if roots != nil {
		roots = roots.Clone()
	}
	transport := &http.Transport{
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 8192,
	}
	return &Client{endpoint, token, &http.Client{
		Transport:     transport,
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Ticket returns the opaque value for a single Selector.Dial call. Failures
// omit URLs, response bodies and request headers. There are no retries.
func (c *Client) Ticket(ctx context.Context) (string, error) {
	if c == nil || c.http == nil || ctx == nil {
		return "", ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, nil)
	if err != nil {
		return "", ErrConfig
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", ErrUnavailable
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusForbidden, http.StatusUnauthorized:
		return "", ErrDenied
	case http.StatusTooManyRequests:
		return "", ErrLimit
	case http.StatusOK:
	default:
		return "", ErrUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, ticketLen+1))
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil || !validTicket(string(data)) {
		return "", ErrUnavailable
	}
	return string(data), nil
}
