// SPDX-License-Identifier: AGPL-3.0-only
// W8-E0-D oracle: dispatcher error classification = errorTypeForError(TranslateToPromqlAPIError(...)).
//
// Ported from:
// - pkg/querier/error_translate_queryable.go (TranslateToPromqlAPIError)
// - pkg/querier/dispatcher.go (errorTypeForError)
// - pkg/api/error/error.go (TypeForError)
// - pkg/util/globalerror/grpc.go (WrapGRPCErrorWithContextError)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/grafana/dskit/cancellation"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/httpgrpc"
	pkgerrors "github.com/pkg/errors"
	"github.com/prometheus/prometheus/promql"
	"google.golang.org/grpc/codes"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/validation"
)

func init() { extraCommands["querier-error-type"] = cmdQuerierErrorType }

type qetNode struct {
	Kind    string   `json:"kind"`
	Msg     string   `json:"msg,omitempty"`
	Code    int      `json:"code,omitempty"`
	Causes  []string `json:"causes,omitempty"`
	CtxErr  string   `json:"ctx_err,omitempty"`
	APIType string   `json:"api_type,omitempty"`
	Inner   *qetNode `json:"inner,omitempty"`
}
type qetCase struct {
	Name     string   `json:"name"`
	Fallback string   `json:"fallback"`
	Err      *qetNode `json:"err"`
}
type qetResult struct {
	Name                   string `json:"name"`
	QueryErrorType         string `json:"query_error_type"`
	Status                 string `json:"status"`
	Message                string `json:"message"`
	Translated             string `json:"translated"`
	Retryable              bool   `json:"retryable"`
	BlocksStoreShouldRetry bool   `json:"blocks_store_should_retry"`
}

// qetAsErrStorage / qetAsErrQueryTimeout mirror errors.As for the two concrete
// promql sentinel types, which is what the translate boundary has to observe.
func qetAsErrStorage(err error) bool {
	var s promql.ErrStorage
	return errors.As(err, &s)
}

func qetAsErrQueryTimeout(err error) bool {
	var t promql.ErrQueryTimeout
	return errors.As(err, &t)
}

// qetTranslateBoundary records what TranslateToPromqlAPIError did. It uses the
// same errors.As checks as the upstream function, so a passthrough that merely
// wraps a pre-existing ErrStorage/ErrQueryTimeout is reported correctly.
func qetTranslateBoundary(in error) (error, string) {
	out := querier.TranslateToPromqlAPIError(in)
	switch {
	case out == nil:
		return out, "nil"
	case qetAsErrStorage(out) && !qetAsErrStorage(in):
		return out, "storage"
	case qetAsErrQueryTimeout(out) && !qetAsErrQueryTimeout(in):
		return out, "query_timeout"
	default:
		return out, "passthrough"
	}
}

func qetBuild(n *qetNode, translated *string) error {
	if n == nil {
		return nil
	}
	inner := func() error { return qetBuild(n.Inner, translated) }
	switch n.Kind {
	case "plain":
		return errors.New(n.Msg)
	case "wrap":
		return fmt.Errorf("%s: %w", n.Msg, inner())
	case "pkg_wrap":
		return pkgerrors.Wrap(inner(), n.Msg)
	case "context_canceled":
		return context.Canceled
	case "deadline_exceeded":
		return context.DeadlineExceeded
	case "deadline_cause": // MQE engine timeout cause, evaluator.go:75
		return fmt.Errorf("%w: %s", context.DeadlineExceeded, n.Msg)
	case "cancellation":
		return cancellation.NewError(inner())
	case "grpc_status":
		var det []proto.Message
		for _, c := range n.Causes {
			det = append(det, &mimirpb.ErrorDetails{Cause: mimirpb.ErrorCause(mimirpb.ErrorCause_value[c])})
		}
		return grpcutil.Status(codes.Code(n.Code), n.Msg, det...).Err()
	case "httpgrpc":
		return httpgrpc.Errorf(n.Code, "%s", n.Msg)
	case "with_ctx": // storegatewaypb custom client: WrapGRPCErrorWithContextError(streamCtx, inner)
		ctx, cancel := context.WithCancel(context.Background())
		if n.CtxErr == "deadline" {
			ctx, cancel = context.WithDeadline(context.Background(), time.Unix(0, 0))
		}
		cancel()
		return globalerror.WrapGRPCErrorWithContextError(ctx, inner())
	case "limit":
		return validation.NewLimitError(n.Msg)
	case "promql_storage":
		return promql.ErrStorage{Err: inner()}
	case "promql_query_timeout":
		return promql.ErrQueryTimeout(n.Msg)
	case "promql_query_canceled":
		return promql.ErrQueryCanceled(n.Msg)
	case "promql_too_many_samples":
		return promql.ErrTooManySamples(n.Msg)
	case "api_error":
		return apierror.New(apierror.Type(n.APIType), n.Msg)
	case "translate": // ErrorTranslateQueryable boundary (dispatcher.go:66)
		out, kind := qetTranslateBoundary(inner())
		*translated = kind
		return out
	}
	panic("unknown kind " + n.Kind)
}

// blocksStoreShouldRetry ports blocksStoreQuerier.shouldRetry
// (pkg/querier/blocks_store_queryable.go:1318) 1:1.
func blocksStoreShouldRetry(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	if st, ok := grpcutil.ErrorToStatus(err); ok {
		return int(st.Code()) != http.StatusUnprocessableEntity
	}

	return true
}

func cmdQuerierErrorType(input []byte) (any, error) {
	var req struct {
		Cases []qetCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	out := make([]qetResult, 0, len(req.Cases))
	for _, c := range req.Cases {
		var tr string
		err := qetBuild(c.Err, &tr)
		r := qetResult{Name: c.Name, Translated: tr}
		if err != nil {
			r.BlocksStoreShouldRetry = blocksStoreShouldRetry(err)
			apiType := apierror.TypeForError(err, apierror.Type(c.Fallback))
			typ, convErr := mimirpb.ErrorTypeFromAPIErrorType(apiType)
			if convErr != nil {
				typ = mimirpb.QUERY_ERROR_TYPE_INTERNAL
			}
			r.QueryErrorType = typ.String()
			r.Status = "ERROR_" + typ.String()[len("QUERY_ERROR_TYPE_"):]
			r.Message = err.Error()
			r.Retryable = apierror.IsRetryableAPIErrorType(apiType)
		}
		out = append(out, r)
	}
	return map[string]any{"results": out}, nil
}
