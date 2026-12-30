package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.etcd.io/bbolt"

	"github.com/ofterm/ofterm/internal/model"
)

var (
	bucketMeta     = []byte("meta")
	bucketSettings = []byte("settings")
	bucketCommands = []byte("commands")
	bucketAudit    = []byte("audit")
	bucketSessions = []byte("sessions")

	schemaVersion = []byte("1")
)

type Store struct {
	db *bbolt.DB
}

func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		for _, b := range [][]byte{bucketMeta, bucketSettings, bucketCommands, bucketAudit, bucketSessions} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		meta := tx.Bucket(bucketMeta)
		if meta.Get([]byte("schema")) == nil {
			return meta.Put([]byte("schema"), schemaVersion)
		}
		return nil
	})
}

func key(uid, id string) []byte { return []byte(uid + "\x00" + id) }

func (s *Store) GetSettings(uid string) (model.Settings, error) {
	settings := model.DefaultSettings()
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucketSettings).Get([]byte(uid))
		if raw == nil {
			return nil
		}
		return json.Unmarshal(raw, &settings)
	})
	return settings, err
}

func (s *Store) SaveSettings(uid string, settings model.Settings) error {
	raw, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketSettings).Put([]byte(uid), raw)
	})
}

func (s *Store) ListCommands(uid string) ([]model.Command, error) {
	var out []model.Command
	err := s.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(bucketCommands).Cursor()
		prefix := []byte(uid + "\x00")
		for k, v := c.Seek(prefix); k != nil && strings.HasPrefix(string(k), string(prefix)); k, v = c.Next() {
			var cmd model.Command
			if json.Unmarshal(v, &cmd) == nil {
				out = append(out, cmd)
			}
		}
		return nil
	})
	if out == nil {
		out = []model.Command{}
	}
	return out, err
}

func (s *Store) SaveCommand(uid string, cmd model.Command) error {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketCommands).Put(key(uid, cmd.ID), raw)
	})
}

func (s *Store) DeleteCommand(uid, id string) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketCommands).Delete(key(uid, id))
	})
}

func (s *Store) SaveSession(record model.SessionRecord) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketSessions).Put(key(record.UID, record.ID), raw)
	})
}

func (s *Store) ListSessions(uid string) ([]model.SessionRecord, error) {
	var out []model.SessionRecord
	err := s.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(bucketSessions).Cursor()
		prefix := []byte(uid + "\x00")
		for k, v := c.Seek(prefix); k != nil && strings.HasPrefix(string(k), string(prefix)); k, v = c.Next() {
			var record model.SessionRecord
			if json.Unmarshal(v, &record) == nil {
				out = append(out, record)
			}
		}
		return nil
	})
	if out == nil {
		out = []model.SessionRecord{}
	}
	return out, err
}

func (s *Store) DeleteSession(uid, id string) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketSessions).Delete(key(uid, id))
	})
}

func (s *Store) SetSessionKeepAlive(uid, id string, keep bool) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSessions)
		k := key(uid, id)
		raw := bucket.Get(k)
		if raw == nil {
			return nil
		}
		var record model.SessionRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			return err
		}
		record.KeepSessions = keep
		updated, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return bucket.Put(k, updated)
	})
}

func (s *Store) ClearSessions() error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		if err := tx.DeleteBucket(bucketSessions); err != nil && err != bbolt.ErrBucketNotFound {
			return err
		}
		_, err := tx.CreateBucket(bucketSessions)
		return err
	})
}

func (s *Store) Audit(uid, action, detail string) {
	_ = s.db.Update(func(tx *bbolt.Tx) error {
		entry := fmt.Sprintf("%d\t%s\t%s\t%s", time.Now().Unix(), uid, action, detail)
		return tx.Bucket(bucketAudit).Put([]byte(time.Now().Format(time.RFC3339Nano)), []byte(entry))
	})
}
