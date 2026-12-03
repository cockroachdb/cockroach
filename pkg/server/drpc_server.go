// Copyright 2025 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package server

import (
	"context"
	"crypto/tls"
	"net"

	"github.com/cockroachdb/cockroach/pkg/rpc"
	"github.com/cockroachdb/cockroach/pkg/security"
	"github.com/cockroachdb/cockroach/pkg/server/srverrors"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"storj.io/drpc"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcserver"
)

// drpcServer wraps a DRPCServer and manages its enabled state. It also tracks
// the current serving mode for health checks.
type drpcServer struct {
	// Embeds logic for managing server mode (initializing, draining, operational).
	serveModeHandler
	// Underlying DRPC server implementation.
	rpc.DRPCServer
}

// newDRPCServer creates and configures a new drpcServer instance. It enables
// DRPC if the experimental setting is on, otherwise returns a dummy server.
func newDRPCServer(
	ctx context.Context,
	rpcCtx *rpc.Context,
	serverRequestMetrics *rpc.ServerRequestMetrics,
	drpcServerMetrics drpcserver.ServerMetrics,
) (*drpcServer, error) {
	drpcServer := &drpcServer{}
	drpcServer.setMode(modeInitializing)

	tlsCfg, err := rpcCtx.GetServerTLSConfig()
	if err != nil {
		return nil, err
	}

	d, err := rpc.NewDRPCServer(
		ctx,
		rpcCtx,
		rpc.WithInterceptor(
			func(path string) error {
				return drpcServer.intercept(path)
			}),
		rpc.WithTLSConfig(tlsCfg),
		rpc.WithTLSCipherRestrict(func(conn net.Conn) error {
			if err := security.TLSCipherRestrict(conn); err != nil {
				return err
			}
			if tlsConn, ok := conn.(*tls.Conn); ok {
				security.RecordTLSHandshake(rpcCtx.Metrics().ServerTLSHandshakes, tlsConn.ConnectionState())
			}
			return nil
		}),
		rpc.WithDRPCMetricsUnaryServerInterceptor(
			rpc.NewDRPCUnaryServerRequestMetricsInterceptor(serverRequestMetrics,
				func(method string) bool {
					return rpc.ShouldRecordRequestMetricsDRPC(rpcCtx.Settings)
				})),
		rpc.WithDRPCMetricsStreamServerInterceptor(
			rpc.NewDRPCStreamServerRequestMetricsInterceptor(serverRequestMetrics,
				func(method string) bool {
					return rpc.ShouldRecordRequestMetricsDRPC(rpcCtx.Settings)
				})),
		rpc.WithDRPCServerMetrics(drpcServerMetrics),
	)
	if err != nil {
		return nil, err
	}

	drpcServer.DRPCServer = d

	if err := rpc.DRPCRegisterHeartbeat(drpcServer, rpcCtx.NewHeartbeatService()); err != nil {
		return nil, err
	}

	return drpcServer, nil
}

// health returns an error if the server is not operational, encoding the error
// with a DRPC code. Returns nil if the server is healthy and operational.
func (s *drpcServer) health(ctx context.Context) error {
	sm := s.mode.get()
	switch sm {
	case modeInitializing:
		return drpcerr.WithCode(errors.New("node is waiting for cluster initialization"), uint64(codes.Unavailable))
	case modeDraining:
		return drpcerr.WithCode(errors.New("node is shutting down"), uint64(codes.Unavailable))
	case modeOperational:
		return nil
	default:
		return srverrors.ServerError(ctx, errors.Newf("unknown mode: %v", sm))
	}
}

// drpcServiceRegistrar is implemented by servers that create a DRPC server and
// registers it with drpc.Mux
type drpcServiceRegistrar interface {
	RegisterDRPCService(drpc.Mux) error
}
