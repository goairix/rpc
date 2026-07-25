package etcd

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type registryClient interface {
	Grant(context.Context, int64) (*clientv3.LeaseGrantResponse, error)
	Put(
		context.Context,
		string,
		string,
		...clientv3.OpOption,
	) (*clientv3.PutResponse, error)
	KeepAlive(
		context.Context,
		clientv3.LeaseID,
	) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Revoke(
		context.Context,
		clientv3.LeaseID,
	) (*clientv3.LeaseRevokeResponse, error)
	Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	Get(
		context.Context,
		string,
		...clientv3.OpOption,
	) (*clientv3.GetResponse, error)
	Status(context.Context, string) (*clientv3.StatusResponse, error)
	Close() error
}
