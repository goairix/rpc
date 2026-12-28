package middleware

import (
	"context"
	"sync"

	"google.golang.org/grpc"
)

type UnaryServerInterceptor func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error)

func Chain(interceptors ...UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	if len(interceptors) == 0 {
		return func(
			ctx context.Context,
			req interface{},
			_ *grpc.UnaryServerInfo,
			handler grpc.UnaryHandler,
		) (interface{}, error) {
			return handler(ctx, req)
		}
	}

	var states sync.Pool
	states.New = func() any {
		state := &unaryChainState{
			interceptors: interceptors,
			handlers:     make([]grpc.UnaryHandler, len(interceptors)+1),
		}
		for index := range state.handlers {
			handlerIndex := index
			state.handlers[index] = func(
				ctx context.Context,
				req interface{},
			) (interface{}, error) {
				return state.invoke(handlerIndex, ctx, req)
			}
		}
		return state
	}

	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		state := states.Get().(*unaryChainState)
		state.info = info
		state.finalHandler = handler
		defer func() {
			state.info = nil
			state.finalHandler = nil
			states.Put(state)
		}()
		return state.handlers[0](ctx, req)
	}
}

type unaryChainState struct {
	interceptors []UnaryServerInterceptor
	handlers     []grpc.UnaryHandler
	info         *grpc.UnaryServerInfo
	finalHandler grpc.UnaryHandler
}

func (s *unaryChainState) invoke(
	index int,
	ctx context.Context,
	req interface{},
) (interface{}, error) {
	if index == len(s.interceptors) {
		return s.finalHandler(ctx, req)
	}
	return s.interceptors[index](ctx, req, s.info, s.handlers[index+1])
}

// StreamChain 构建流式拦截器调用链（使用 sync.Pool 复用状态，避免每次建流分配闭包链）
func StreamChain(interceptors ...grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	if len(interceptors) == 0 {
		return func(
			srv interface{},
			ss grpc.ServerStream,
			_ *grpc.StreamServerInfo,
			handler grpc.StreamHandler,
		) error {
			return handler(srv, ss)
		}
	}

	var states sync.Pool
	states.New = func() any {
		state := &streamChainState{
			interceptors: interceptors,
			handlers:     make([]grpc.StreamHandler, len(interceptors)+1),
		}
		for index := range state.handlers {
			handlerIndex := index
			state.handlers[index] = func(
				srv interface{},
				ss grpc.ServerStream,
			) error {
				return state.invoke(handlerIndex, srv, ss)
			}
		}
		return state
	}

	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		state := states.Get().(*streamChainState)
		state.info = info
		state.finalHandler = handler
		defer func() {
			state.info = nil
			state.finalHandler = nil
			states.Put(state)
		}()
		return state.handlers[0](srv, ss)
	}
}

type streamChainState struct {
	interceptors []grpc.StreamServerInterceptor
	handlers     []grpc.StreamHandler
	info         *grpc.StreamServerInfo
	finalHandler grpc.StreamHandler
}

func (s *streamChainState) invoke(
	index int,
	srv interface{},
	ss grpc.ServerStream,
) error {
	if index == len(s.interceptors) {
		return s.finalHandler(srv, ss)
	}
	return s.interceptors[index](srv, ss, s.info, s.handlers[index+1])
}
