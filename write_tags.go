package chunkdb

import "strconv"

const maxWriteTagBytes = 256

// WithTag sends TAG on a block or chunk write. It overrides the session's
// default_tag. A nil or empty slice sends an explicit empty tag.
// Within a transaction it must match the tag selected at BEGIN.
func WithTag(tag []byte) WriteOption {
	tag = append([]byte{}, tag...)
	return func(o *writeOptions) { o.tag = tag }
}

// TxTag sends TAG on BEGIN and selects the tag for every write in the
// transaction. A nil or empty slice overrides default_tag with an empty tag.
// TxTag cannot be combined with [TxReadOnly].
func TxTag(tag []byte) TxOption {
	tag = append([]byte{}, tag...)
	return func(o *txOptions) { o.tag = tag }
}

func validateTag(command string, tag []byte) error {
	if len(tag) > maxWriteTagBytes {
		return requestErrorf(command, "TAG takes at most %d bytes", maxWriteTagBytes)
	}
	return nil
}

func validateWriteMetadata(command string, options writeOptions) error {
	if err := validatePublish(command, options.publish); err != nil {
		return err
	}
	return validateTag(command, options.tag)
}

func appendTag(statement string, params [][]byte, tag []byte) (string, [][]byte) {
	if tag == nil {
		return statement, params
	}
	return statement + " TAG $" + strconv.Itoa(len(params)+1), append(params, tag)
}
