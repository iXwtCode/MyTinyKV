package standalone_storage

import (
	"github.com/Connor1996/badger"
	"github.com/pingcap-incubator/tinykv/kv/config"
	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// StandAloneStorage is an implementation of `Storage` for a single-node TinyKV instance. It does not
// communicate with other nodes and all data is stored locally.
type StandAloneStorage struct {
	// Your Data Here (1).
	en *engine_util.Engines
	//server *server.Server
}

func NewStandAloneStorage(conf *config.Config) *StandAloneStorage {
	skv := engine_util.CreateDB(conf.DBPath, false)
	rkv := engine_util.CreateDB("./temp/raft", false)
	eng := engine_util.NewEngines(skv, rkv, conf.DBPath, "./temp/raft")
	return &StandAloneStorage{eng}
}

func (s *StandAloneStorage) Start() error {
	//log.Info("start")
	return nil
}

func (s *StandAloneStorage) Stop() error {
	// Your Code Here (1).
	//log.Info("stop")
	err := s.en.Close()
	return err
}

func (s *StandAloneStorage) Reader(ctx *kvrpcpb.Context) (storage.StorageReader, error) {
	// Your Code Here (1).
	reader := NewStandAloneReader(s.en.Kv)
	return reader, nil
}

func (s *StandAloneStorage) Write(ctx *kvrpcpb.Context, batch []storage.Modify) error {
	w := engine_util.WriteBatch{}
	for _, b := range batch {
		cf, key, val := b.Cf(), b.Key(), b.Value()
		switch b.Data.(type) {
		case storage.Delete:
			w.DeleteCF(cf, key)
		case storage.Put:
			w.SetCF(cf, key, val)
		}
	}
	return s.en.WriteKV(&w)
}

type StandAloneReader struct {
	db      *badger.DB
	iters   []*engine_util.BadgerIterator
	txns    []*badger.Txn
	iterCnt int
}

func NewStandAloneReader(db *badger.DB) *StandAloneReader {
	return &StandAloneReader{db: db, iterCnt: 0}
}

func (sr *StandAloneReader) GetCF(cf string, key []byte) ([]byte, error) {
	var value []byte
	sr.db.View(func(txn *badger.Txn) error {
		k := engine_util.KeyWithCF(cf, key)
		item, err := txn.Get(k)
		if err != nil {
			return err
		}
		value, err = item.Value()
		return err
	})
	return value, nil
}

func (sr *StandAloneReader) IterCF(cf string) engine_util.DBIterator {
	txn := sr.db.NewTransaction(false)
	iter := engine_util.NewCFIterator(cf, txn)
	sr.txns = append(sr.txns, txn)
	sr.iters = append(sr.iters, iter)
	sr.iterCnt += 1
	return iter
}

func (sr *StandAloneReader) Close() {
	for i := 0; i < sr.iterCnt; i++ {
		iter := sr.iters[i]
		iter.Close()
	}

	for i := 0; i < sr.iterCnt; i++ {
		sr.txns[i].Discard()
	}
}
