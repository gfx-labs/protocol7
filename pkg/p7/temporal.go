package p7

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/gfx-labs/protocol7/pkg/internal/spiffetls"
)

// TemporalSPIFFE turns on mutual TLS to Temporal with X.509 SVIDs from the
// SPIFFE Workload API. The zero value keeps the connection in plaintext.
type TemporalSPIFFE struct {
	// Socket is the Workload API address, such as
	// unix:///run/spire/agent-sockets/api.sock. Empty uses the
	// SPIFFE_ENDPOINT_SOCKET environment variable.
	Socket string
	// ServerID is the SPIFFE ID the Temporal frontend must present, such as
	// spiffe://example.org/temporal/frontend. Setting it turns mutual TLS on.
	ServerID string
}

// workloadAPITimeout bounds the wait for this workload's first SVID.
const workloadAPITimeout = time.Minute

// NewTemporalClient returns a lazy Temporal client made from options. With
// spiffe set, the client presents this workload's SVID, which the Workload
// API renews, and accepts only a server that presents spiffe.ServerID.
// Options without a DataConverter get DataConverter.
// Call closeClient, not the client's Close, when done: it closes the client
// and then the source of its certificates.
func NewTemporalClient(options client.Options, spiffe TemporalSPIFFE) (temporalClient client.Client, closeClient func() error, err error) {
	if options.DataConverter == nil {
		options.DataConverter = DataConverter()
	}
	if spiffe.ServerID == "" {
		if spiffe.Socket != "" {
			return nil, nil, errors.New("a SPIFFE Workload API socket is set without the Temporal server's SPIFFE ID")
		}
		temporalClient, err := client.NewLazyClient(options)
		if err != nil {
			return nil, nil, err
		}
		return temporalClient, func() error { temporalClient.Close(); return nil }, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), workloadAPITimeout)
	defer cancel()
	tlsConfig, closeSource, err := spiffetls.ClientConfig(ctx, spiffe.Socket, spiffe.ServerID)
	if err != nil {
		return nil, nil, fmt.Errorf("Temporal server SPIFFE: %w", err)
	}
	options.ConnectionOptions.TLS = tlsConfig
	temporalClient, err = client.NewLazyClient(options)
	if err != nil {
		return nil, nil, errors.Join(err, closeSource())
	}
	closeClient = func() error {
		temporalClient.Close()
		return closeSource()
	}
	return temporalClient, closeClient, nil
}
