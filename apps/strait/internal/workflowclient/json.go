package workflowclient

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"unicode/utf8"
)

var (
	errTooDeep = errors.New("JSON nests deeper than the protocol allows")
	errNotUTF8 = errors.New("JSON that is not valid UTF-8")
)

// checkJSON refuses what the protocol refuses: text that is not one valid JSON value, is not UTF-8,
// or nests deeper than maxJSONDepth. NaN is not JSON, so the decoder refuses it too.
func checkJSON(body []byte) error {
	if !utf8.Valid(body) {
		return errNotUTF8
	}
	dec := jsontext.NewDecoder(bytes.NewReader(body), jsontext.AllowDuplicateNames(true))
	for {
		if _, err := dec.ReadToken(); err != nil {
			return err
		}
		if dec.StackDepth() > maxJSONDepth {
			return errTooDeep
		}
		if dec.StackDepth() == 0 {
			break
		}
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return errMoreThanOne
	}
	return nil
}

var errMoreThanOne = errors.New("more than one JSON value")

// marshalValue turns what customer code returned into the JSON of a result. A value that cannot
// become JSON is an error of type strait.not_json.
func marshalValue(value any) (jsontext.Value, error) {
	if raw, ok := value.(jsontext.Value); ok {
		if err := checkJSON(raw); err != nil {
			return nil, notJSON(err)
		}
		return raw, nil
	}
	out, err := json.Marshal(value, json.FormatNilSliceAsNull(true), json.FormatNilMapAsNull(true))
	if err != nil {
		return nil, notJSON(err)
	}
	if err := checkJSON(out); err != nil {
		return nil, notJSON(err)
	}
	return out, nil
}

func notJSON(err error) *Error {
	return &Error{Type: TypeNotJSON, Message: "the value cannot become JSON: " + err.Error(), Retry: new(false)}
}
