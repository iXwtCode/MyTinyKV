package server

import (
	"context"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/log"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// The functions below are Server's Raw API. (implements TinyKvServer).
// Some helper methods can be found in sever.go in the current directory

// RawGet return the corresponding Get response based on RawGetRequest's CF and Key fields
func (server *Server) RawGet(_ context.Context, req *kvrpcpb.RawGetRequest) (*kvrpcpb.RawGetResponse, error) {
	// Your Code Here (1).
	ctx := kvrpcpb.Context{}
	r, err := server.storage.Reader(&ctx)
	if err != nil {
		log.Fatal(err)
	}

	resp := kvrpcpb.RawGetResponse{}
	val, _ := r.GetCF(req.GetCf(), req.GetKey())
	if val == nil {
		resp.NotFound = true
	} else {
		resp.NotFound = false
	}
	resp.Value = val

	r.Close()
	return &resp, nil
}

// RawPut puts the target data into storage and returns the corresponding response
func (server *Server) RawPut(_ context.Context, req *kvrpcpb.RawPutRequest) (*kvrpcpb.RawPutResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using Storage.Modify to store data to be modifiedc
	ctx := kvrpcpb.Context{}
	p := storage.Put{
		Key:   req.Key,
		Value: req.Value,
		Cf:    req.Cf,
	}
	m := make([]storage.Modify, 1)
	m[0] = storage.Modify{Data: p}
	err := server.storage.Write(&ctx, m)

	resp := kvrpcpb.RawPutResponse{}
	return &resp, err
}

// RawDelete delete the target data from storage and returns the corresponding response
func (server *Server) RawDelete(_ context.Context, req *kvrpcpb.RawDeleteRequest) (*kvrpcpb.RawDeleteResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using Storage.Modify to store data to be deleted
	ctx := kvrpcpb.Context{}
	d := storage.Delete{
		Key: req.Key,
		Cf:  req.Cf,
	}
	m := make([]storage.Modify, 1)
	m[0] = storage.Modify{d}
	server.storage.Write(&ctx, m)

	resp := kvrpcpb.RawDeleteResponse{}
	return &resp, nil
}

// RawScan scan the data starting from the start key up to limit. and return the corresponding result
func (server *Server) RawScan(_ context.Context, req *kvrpcpb.RawScanRequest) (*kvrpcpb.RawScanResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using reader.IterCF
	ctx := kvrpcpb.Context{}
	r, err := server.storage.Reader(&ctx)
	defer r.Close()

	//if err != nil {
	//	return nil, err
	//}
	iter := r.IterCF(req.Cf)
	iter.Seek(req.StartKey)
	var kvs []*kvrpcpb.KvPair
	for i := uint32(0); i < req.Limit && iter.Valid(); i++ {
		item := iter.Item()
		val, _ := item.Value()
		kv := kvrpcpb.KvPair{
			Key:   item.Key(),
			Value: val,
		}
		kvs = append(kvs, &kv)
		iter.Next()
	}

	resp := new(kvrpcpb.RawScanResponse)
	resp.Kvs = kvs
	return resp, err
}
