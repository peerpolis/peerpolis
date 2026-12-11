package api

import (
	"context"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// remoteDaemon is the narrow, in-process reuse seam between the HTTP control
// console and the existing gRPC service. Every method is implemented by
// *GRPCServer, so the console maps JSON to the same business logic the CLI and
// desktop clients use and duplicates none of it.
type remoteDaemon interface {
	GetNodeStatus(context.Context, *pbv1.GetNodeStatusRequest) (*pbv1.GetNodeStatusResponse, error)
	GetTransferStatus(context.Context, *pbv1.GetTransferStatusRequest) (*pbv1.GetTransferStatusResponse, error)
	CloseTransfer(context.Context, *pbv1.CloseTransferRequest) (*pbv1.CloseTransferResponse, error)
}

// remoteLibrary is the read-only projection the console renders. It is the same
// interface (and implementation) the Core M34 media server uses, reusing the
// symlink-safe library file access instead of adding a second traversal guard.
type remoteLibrary = MediaServerLibrary
