package replication

import (
	"errors"
	"fmt"

	"github.com/fr33dman/gobox/outbox"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

type decoder struct {
	schema        string
	relations     map[uint32]*pglogrepl.RelationMessage
	types         *pgtype.Map
	inTransaction bool
	pending       []outbox.Event
}

var errMissingRelation = errors.New("missing metadata for relation")

func newDecoder(schema string) *decoder {
	return &decoder{
		schema:    schema,
		relations: make(map[uint32]*pglogrepl.RelationMessage),
		types:     pgtype.NewMap(),
	}
}

// apply returns a nonzero checkpoint only at COMMIT, including transactions
// with no matching inserts. The next BEGIN cannot reuse the emitted slice.
func (d *decoder) apply(message pglogrepl.Message) (walBatch, error) {
	switch msg := message.(type) {
	case *pglogrepl.BeginMessage:
		d.inTransaction = true
		d.pending = nil
	case *pglogrepl.RelationMessage:
		d.relations[msg.RelationID] = msg
	case *pglogrepl.InsertMessage:
		return walBatch{}, d.insert(msg)
	case *pglogrepl.CommitMessage:
		batch := walBatch{Events: d.pending, Checkpoint: msg.TransactionEndLSN}
		d.inTransaction = false
		d.pending = nil

		return batch, nil
	}

	return walBatch{}, nil
}

func (d *decoder) insert(msg *pglogrepl.InsertMessage) error {
	relation := d.relations[msg.RelationID]
	if relation == nil {
		return fmt.Errorf("%w %d", errMissingRelation, msg.RelationID)
	}
	if relation.Namespace != d.schema || relation.RelationName != "outbox" {
		return nil
	}

	event, err := decodeOutboxInsert(d.types, relation, msg.Tuple)
	if err != nil {
		return err
	}
	d.pending = append(d.pending, event)

	return nil
}
