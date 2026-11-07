package agent

import "time"

// NewDialer is newDialer, for the package's external tests.
func NewDialer(databaseURL, slot, publication string) (Dialer, error) {
	return newDialer(databaseURL, slot, publication)
}

// SetRetries changes how a client repeats a failed request, so a test can
// make a refusal reach the windower rather than be absorbed by the client.
func (c *Client) SetRetries(n int, wait time.Duration) {
	c.retries, c.retryWait = n, wait
}

// LagSeconds is lagSeconds, for the package's external tests.
var LagSeconds = lagSeconds
